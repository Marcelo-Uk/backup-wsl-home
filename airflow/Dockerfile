FROM apache/airflow:2.9.3

ARG AIRFLOW_VERSION=2.9.3
ARG PYTHON_VERSION=3.12

USER airflow

COPY etl_requirements_runtime.txt /tmp/etl_requirements_runtime.txt
RUN pip install --no-cache-dir \
  --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt" \
  -r /tmp/etl_requirements_runtime.txt

