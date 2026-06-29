from datetime import datetime
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.operators.python import PythonOperator


PROJECT_DIR = "/opt/etl/football-pipeline"


def validate_dw():
    """
    Validação objetiva:
    - lista tabelas em todos schemas
    - conta linhas por tabela
    - falha se não existir nenhuma tabela (para evitar 'subjetivo')
    """
    hook = PostgresHook(postgres_conn_id="football_postgres")
    conn = hook.get_conn()
    cur = conn.cursor()

    cur.execute("""
        SELECT table_schema, table_name
        FROM information_schema.tables
        WHERE table_type='BASE TABLE'
          AND table_schema NOT IN ('pg_catalog', 'information_schema')
        ORDER BY table_schema, table_name;
    """)
    tables = cur.fetchall()

    if not tables:
        raise ValueError("Nenhuma tabela encontrada no DW (banco football). Verifique se o load foi executado e/ou schema alvo.")

    # Contagem por tabela
    counts = []
    for schema, table in tables:
        cur.execute(f'SELECT COUNT(*) FROM "{schema}"."{table}";')
        n = cur.fetchone()[0]
        counts.append((schema, table, n))

    # Log “printável”
    print("== TABELAS ENCONTRADAS E CONTAGENS ==")
    for schema, table, n in counts:
        print(f"{schema}.{table}: {n}")

    cur.close()
    conn.close()


with DAG(
    dag_id="etl_football_pipeline",
    start_date=datetime(2026, 1, 1),
    schedule=None,      # manual (depois podemos colocar schedule)
    catchup=False,
    tags=["tcc", "etl", "football"],
) as dag:

    extract = BashOperator(
        task_id="extract_statsbomb",
        bash_command=f"cd {PROJECT_DIR} && python -u etl_pipeline/extract/extract_statsbomb.py",
    )

    transform = BashOperator(
        task_id="transform_build",
        bash_command=f"cd {PROJECT_DIR} && python -u etl_pipeline/transform/run_transform.py",
    )

    load = BashOperator(
        task_id="load_to_postgres",
        bash_command=f"cd {PROJECT_DIR} && python -u etl_pipeline/load/load_to_postgres.py",
    )

    validate = PythonOperator(
        task_id="validate_dw_counts",
        python_callable=validate_dw,
    )

    extract >> transform >> load >> validate
