"""A throwaway Airflow home for parsing Dags, so Dags see the service's layout instead of the user's ~/airflow:
AIRFLOW_HOME with ``dags`` linking to the Dag folder (/usr/local/airflow and /usr/local/airflow/dags on the service),
a SQLite metadata database and no Cosmos cache.

Airflow reads AIRFLOW_HOME and ``$AIRFLOW_HOME/airflow.cfg`` and sets up the ORM when it is first imported, so the
environment must be entered before Airflow is imported; this module does not import it at import time.
"""

import contextlib
import logging
import os
import shutil
import sys
import tempfile
from collections.abc import Iterator
from dataclasses import dataclass, field
from pathlib import Path

from dag_converter.console_config import print_info

SQL_ALCHEMY_CONN_ENV = "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN"
# Files of the Airflow home that are the converter's own, never linked from the project folder
AIRFLOW_HOME_FILES = {"dags", "airflow.cfg", "airflow.db", "webserver_config.py", "logs"}


@dataclass
class AirflowEnv:
    home: Path
    # (link in the temporary home, the project folder's file or folder it links to)
    project_links: list[tuple[str, str]] = field(default_factory=list)


_active: AirflowEnv | None = None


@contextlib.contextmanager
def isolated_airflow_env(dag_root: Path, keep: bool = False) -> Iterator[AirflowEnv]:
    """Set the Airflow environment for parsing; variables the user set are kept. Reentrant: a nested call reuses the
    active environment. ``keep`` leaves the temporary Airflow home in place for debugging."""
    global _active
    if _active:
        yield _active
        return
    dag_root = Path(dag_root).absolute()
    env = AirflowEnv(home=Path(tempfile.mkdtemp(prefix="dag-converter-airflow-")).absolute())
    (env.home / "dags").symlink_to(dag_root)
    user_db = any(os.environ.get(SQL_ALCHEMY_CONN_ENV + suffix) for suffix in ("", "_CMD", "_SECRET"))
    wanted = {
        "AIRFLOW_HOME": str(env.home),
        "AIRFLOW__CORE__DAGS_FOLDER": str(env.home / "dags"),
        **({} if user_db else {SQL_ALCHEMY_CONN_ENV: f"sqlite:///{env.home / 'airflow.db'}"}),
        "AIRFLOW__CORE__LOAD_EXAMPLES": "False",
        # Cosmos caches dbt ls output in an Airflow Variable, which needs the metadata DB; useless for one parse
        "AIRFLOW__COSMOS__ENABLE_CACHE": "False",
    }
    new_env = {k: v for k, v in wanted.items() if k not in os.environ}

    # In the MWAA layout the Dag folder is <project>/dags, so the project folder is the Airflow home: its other files
    # and folders are linked in, so paths the Dag builds from AIRFLOW_HOME (e.g. a dbt virtualenv) exist
    if "AIRFLOW_HOME" in new_env and dag_root.name == "dags":
        for entry in sorted(dag_root.parent.iterdir()):
            if entry.name not in AIRFLOW_HOME_FILES:
                (env.home / entry.name).symlink_to(entry)
                env.project_links.append((str(env.home / entry.name), str(entry)))

    os.environ.update(new_env)
    if new_env:
        print_info(f"Parsing with a temporary Airflow home {env.home} (set {', '.join(new_env)})")
    _active = env
    reconfigured = False
    try:
        reconfigured = _sync_orm()
        # A database the user configured is never migrated
        if SQL_ALCHEMY_CONN_ENV in new_env:
            _create_metadata_db()
        yield env
    finally:
        _active = None
        for key in new_env:
            os.environ.pop(key, None)
        if reconfigured:
            _sync_orm()
        if keep:
            print_info(f"Kept the temporary Airflow home {env.home}")
        else:
            shutil.rmtree(env.home, ignore_errors=True)


def _sync_orm() -> bool:
    """If Airflow is already imported (as in tests), point its settings and ORM at the current environment: the
    configuration reads environment variables on every call, but the ORM engine is created on import."""
    if "airflow.settings" not in sys.modules:
        return False
    from airflow import settings
    from airflow.configuration import conf

    url = conf.get("database", "sql_alchemy_conn")
    dags_folder = os.path.expanduser(conf.get("core", "dags_folder"))
    if url == settings.SQL_ALCHEMY_CONN and dags_folder == settings.DAGS_FOLDER:
        return False
    settings.configure_vars()
    settings.dispose_orm(do_log=False)
    settings.configure_orm()
    return True


def _create_metadata_db() -> None:
    """Create the schema of the temporary metadata DB (``airflow db migrate`` on an empty DB), for Dags that use
    Variables or the Cosmos cache while parsing; it takes about half a second."""
    from airflow.utils import db

    logging.disable(logging.INFO)
    try:
        db.initdb()
    finally:
        logging.disable(logging.NOTSET)
