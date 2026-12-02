import os
import tempfile

# Run commands in place: never build the managed conversion environment during tests
os.environ["DAG_CONVERTER_MANAGED_ENV"] = "1"
# Never touch the real conversion cache
_cache_home = tempfile.mkdtemp(prefix="dag-converter-test-cache-")
os.environ["XDG_CACHE_HOME"] = _cache_home
os.environ["LOCALAPPDATA"] = _cache_home
# Import Airflow with an empty home so tests never read the developer's ~/airflow/airflow.cfg, then unset it so the
# converter sets up its own Airflow environment, as it does for users
os.environ["AIRFLOW_HOME"] = tempfile.mkdtemp(prefix="dag-converter-test-airflow-home-")
import airflow.configuration  # noqa: E402, F401

del os.environ["AIRFLOW_HOME"]
