"""One Dag per region in configs/regions.txt; uses a local helper package, a third-party package and a script."""

from datetime import datetime
from pathlib import Path

import yaml  # noqa: F401  pre-installed on the service, not bundled
from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator
from common.utils import report

HERE = Path(__file__).parent
REGIONS = (HERE / "configs" / "regions.txt").read_text().split()

for region in REGIONS:
    with DAG(f"report_{region.replace('-', '_')}", start_date=datetime(2024, 1, 1), schedule=None) as dag:
        run = PythonOperator(task_id="report", python_callable=report, op_args=[region])
        finish = BashOperator(task_id="finish", bash_command=f"bash {HERE}/scripts/finish.sh ")
        run >> finish
    globals()[dag.dag_id] = dag
