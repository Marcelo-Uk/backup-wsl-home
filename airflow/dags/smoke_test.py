from datetime import datetime
from airflow import DAG
from airflow.operators.bash import BashOperator

with DAG(
    dag_id="smoke_test",
    start_date=datetime(2026, 1, 1),
    schedule=None,   # só roda manualmente
    catchup=False,
    tags=["tcc", "test"],
) as dag:

    t1 = BashOperator(
        task_id="print_date",
        bash_command="date; echo 'Airflow OK - smoke test'",
    )

    t2 = BashOperator(
        task_id="list_dags_folder",
        bash_command="ls -la /opt/airflow/dags",
    )

    t1 >> t2
