from datetime import datetime
from airflow import DAG
from airflow.providers.postgres.operators.postgres import PostgresOperator

with DAG(
    dag_id="football_db_check",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["tcc", "db", "football"],
) as dag:

    check_version = PostgresOperator(
        task_id="check_postgres_version",
        postgres_conn_id="football_postgres",
        sql="SELECT version();",
    )

    count_public_tables = PostgresOperator(
        task_id="count_public_tables_public",
        postgres_conn_id="football_postgres",
        sql="""
        SELECT COUNT(*) AS qtd_tabelas_public
        FROM information_schema.tables
        WHERE table_schema = 'public';
        """,
    )

    check_version >> count_public_tables
