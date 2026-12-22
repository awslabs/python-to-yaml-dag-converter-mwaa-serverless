"""One Dag per region in configs/regions.txt; uses a local helper package, a third-party package, a script, a
template folder and a tool installed in the Dag folder."""

from datetime import datetime
from pathlib import Path

import yaml  # noqa: F401  pre-installed on the service, not bundled
from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator
from common.utils import report

HERE = Path(__file__).parent
REGIONS = (HERE / "configs" / "regions.txt").read_text().split()


def summarize():
    print("all regions done")


for region in REGIONS:
    with DAG(f"report_{region.replace('-', '_')}", start_date=datetime(2024, 1, 1), schedule=None) as dag:
        run = PythonOperator(task_id="report", python_callable=report, op_args=[region])
        templates = BashOperator(task_id="templates", bash_command=f"ls {HERE}/templates")
        tool = BashOperator(task_id="tool", bash_command=f"{HERE}/python3-virtualenv/tool/bin/tool --version")
        finish = BashOperator(task_id="finish", bash_command=f"bash {HERE}/scripts/finish.sh ")
        done = PythonOperator(task_id="summarize", python_callable=summarize)
        run >> templates >> tool >> finish >> done
    globals()[dag.dag_id] = dag
