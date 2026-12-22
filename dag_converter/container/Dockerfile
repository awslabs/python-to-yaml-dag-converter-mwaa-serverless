FROM public.ecr.aws/amazonlinux/amazonlinux:2023

RUN dnf install -y python3.12 python3.12-pip && dnf clean all && rm -rf /var/cache/dnf

ARG AIRFLOW_CONSTRAINTS=https://raw.githubusercontent.com/apache/airflow/constraints-3.0.6/constraints-3.12.txt

COPY dag_converter/container/edit_constraints.py dag_converter/container/service-*.txt /opt/dag-converter/

RUN curl -fsSL "$AIRFLOW_CONSTRAINTS" -o /tmp/constraints.txt \
    && python3.12 /opt/dag-converter/edit_constraints.py /tmp/constraints.txt /opt/dag-converter/service-constraints.txt \
    && python3.12 -m venv /opt/venv \
    && /opt/venv/bin/pip install --no-cache-dir -r /opt/dag-converter/service-requirements.txt -c /tmp/constraints.txt \
    && /opt/venv/bin/pip install --no-cache-dir typer rich -c /tmp/constraints.txt \
    && /opt/venv/bin/pip check \
    && rm /tmp/constraints.txt

RUN mkdir -p /usr/local/airflow/dags /tmp/home /tmp/airflow \
    && chmod 1777 /tmp /tmp/home /tmp/airflow /usr/local/airflow/dags \
    && chmod 755 /usr/local/airflow

COPY dag_converter /opt/dag-converter/dag_converter

ENV PATH=/opt/venv/bin:$PATH \
    PYTHONPATH=/opt/dag-converter \
    DAG_CONVERTER_IN_CONTAINER=1 \
    AIRFLOW_HOME=/usr/local/airflow \
    AIRFLOW__CORE__DAGS_FOLDER=/usr/local/airflow/dags \
    AIRFLOW_CONFIG=/tmp/airflow/airflow.cfg \
    AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=sqlite:////tmp/airflow/airflow.db \
    AIRFLOW__LOGGING__BASE_LOG_FOLDER=/tmp/airflow/logs \
    AIRFLOW__CORE__LOAD_EXAMPLES=False \
    AIRFLOW_CONN_AWS_DEFAULT=aws:// \
    AIRFLOW_CONN_DUCKDB_DEFAULT='{"conn_type": "duckdb_aws"}' \
    HOME=/tmp/home \
    PYTHONDONTWRITEBYTECODE=1

WORKDIR /usr/local/airflow
ENTRYPOINT ["/opt/venv/bin/python", "-m", "dag_converter.cli"]
