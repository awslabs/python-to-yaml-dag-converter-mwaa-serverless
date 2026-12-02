import os
import subprocess
import sys
import tempfile
from pathlib import Path
from unittest.mock import patch

import pytest
from airflow import settings

from dag_converter import code_package
from dag_converter.airflow_env import isolated_airflow_env

VARS = (
    "AIRFLOW_HOME",
    "AIRFLOW__CORE__DAGS_FOLDER",
    "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN",
    "AIRFLOW__CORE__LOAD_EXAMPLES",
    "AIRFLOW__COSMOS__ENABLE_CACHE",
)


@pytest.fixture
def clean_env(monkeypatch):
    for key in VARS:
        monkeypatch.delenv(key, raising=False)


@pytest.mark.usefixtures("clean_env")
def test_environment_is_set_and_restored(tmp_path):
    old_conn = settings.SQL_ALCHEMY_CONN
    with isolated_airflow_env(tmp_path) as env:
        home = env.home
        assert os.environ["AIRFLOW_HOME"] == str(home)
        assert os.environ["AIRFLOW__CORE__DAGS_FOLDER"] == str(home / "dags")
        assert (home / "dags").resolve() == tmp_path.resolve()
        assert os.environ["AIRFLOW__CORE__LOAD_EXAMPLES"] == "False"
        assert os.environ["AIRFLOW__COSMOS__ENABLE_CACHE"] == "False"
        assert f"sqlite:///{home / 'airflow.db'}" == settings.SQL_ALCHEMY_CONN
        with isolated_airflow_env(tmp_path / "other") as nested:
            assert nested is env
    assert not any(key in os.environ for key in VARS)
    assert old_conn == settings.SQL_ALCHEMY_CONN
    assert not home.exists()


@pytest.mark.usefixtures("clean_env")
def test_user_settings_are_kept(tmp_path):
    with patch.dict(os.environ, {"AIRFLOW__COSMOS__ENABLE_CACHE": "True"}):
        with isolated_airflow_env(tmp_path) as env:
            assert os.environ["AIRFLOW__COSMOS__ENABLE_CACHE"] == "True"
        assert os.environ["AIRFLOW__COSMOS__ENABLE_CACHE"] == "True"
    # The user's Airflow home is used as it is, without the project folder's links
    (tmp_path / "configs").mkdir()
    with patch.dict(os.environ, {"AIRFLOW_HOME": str(tmp_path)}), isolated_airflow_env(tmp_path / "dags") as env:
        assert os.environ["AIRFLOW_HOME"] == str(tmp_path)
        assert env.project_links == []


@pytest.mark.usefixtures("clean_env")
def test_user_database_is_never_migrated(tmp_path):
    conn = f"sqlite:///{tmp_path / 'user.db'}"
    with patch("airflow.utils.db.initdb") as initdb:
        with patch.dict(os.environ, {"AIRFLOW__DATABASE__SQL_ALCHEMY_CONN": conn}), isolated_airflow_env(tmp_path):
            pass
        initdb.assert_not_called()
        with isolated_airflow_env(tmp_path):
            pass
        initdb.assert_called_once()


@pytest.mark.usefixtures("clean_env")
def test_project_folder_is_linked_into_the_home(tmp_path):
    (tmp_path / "dags").mkdir()
    for name in ("configs", "airflow.cfg", "logs"):
        (tmp_path / name).mkdir()
    with isolated_airflow_env(tmp_path / "dags") as env:
        assert env.project_links == [(str(env.home / "configs"), str(tmp_path / "configs"))]
        assert (env.home / "configs").resolve() == tmp_path / "configs"
        assert not (env.home / "airflow.cfg").exists()


@pytest.mark.usefixtures("clean_env")
def test_metadata_db_failure_fails_and_restores_the_environment(tmp_path):
    with (
        patch("airflow.utils.db.initdb", side_effect=RuntimeError("no db")),
        pytest.raises(RuntimeError, match="no db"),
        isolated_airflow_env(tmp_path),
    ):
        pass
    assert not any(key in os.environ for key in VARS)


@pytest.mark.usefixtures("clean_env")
def test_dags_link_maps_to_the_service(tmp_path):
    root = tmp_path / "dags"
    root.mkdir()
    with isolated_airflow_env(root) as env:
        mappings = code_package.path_mappings(root, [], env.home)
        paths = {"a": f"{env.home}/dags/x.csv", "b": f"{env.home}/logs", "c": f"{root}/y.csv"}
        assert code_package.rewrite_paths(paths, mappings) == {
            "a": "/usr/local/airflow/dags/x.csv",
            "b": "/usr/local/airflow/logs",
            "c": "/usr/local/airflow/dags/y.csv",
        }


def test_cli_does_not_use_the_users_airflow_home():
    """The real CLI in a fresh process, so Airflow is first imported inside the environment."""
    with tempfile.TemporaryDirectory() as tmp:
        work = Path(tmp).resolve()
        home, temp, dags = work / "home", work / "tmp", work / "dags"
        for folder in (home / "airflow", temp, dags):
            folder.mkdir(parents=True)
        user_cfg = "[converter_test]\nmarker = from_home_airflow_cfg\n"
        (home / "airflow" / "airflow.cfg").write_text(user_cfg)
        (dags / "simple.py").write_text(
            "from datetime import datetime\n"
            "from airflow import DAG\n"
            "from airflow.configuration import conf\n"
            "from airflow.models import Variable\n"
            "from airflow.providers.standard.operators.bash import BashOperator\n"
            "Variable.set('k', 'v')\n"
            "marker = conf.get('converter_test', 'marker', fallback='unset')\n"
            "with DAG('simple', start_date=datetime(2024, 1, 1), schedule=None) as dag:\n"
            "    BashOperator(task_id='b', bash_command=f'echo {marker} ' + Variable.get('k'))\n"
        )
        env = {k: v for k, v in os.environ.items() if not k.startswith("AIRFLOW")}
        env.update(HOME=str(home), TMPDIR=str(temp), PYTHONPATH=str(Path(__file__).resolve().parents[2]))
        command = [sys.executable, "-m", "dag_converter.cli", "convert", str(dags / "simple.py")]
        command += ["--output", str(work / "out"), "--skip-mwaa-serverless-managed-env"]
        result = subprocess.run(command, cwd=work, env=env, capture_output=True, text=True, timeout=300)
        assert result.returncode == 0, result.stdout + result.stderr
        assert "bash_command: echo unset v" in (work / "out" / "simple.yaml").read_text()
        assert [p.name for p in (home / "airflow").iterdir()] == ["airflow.cfg"]
        assert (home / "airflow" / "airflow.cfg").read_text() == user_cfg
        assert not [p.name for p in temp.iterdir() if p.name.startswith("dag-converter-airflow-")]
