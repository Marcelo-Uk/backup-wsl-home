from datetime import datetime
import time

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook


PROJECT_DIR = "/opt/etl/football-pipeline"
ENV_FILE = "/opt/airflow/config/.env.football"

TARGET_SCHEMA = "football"
TARGET_TABLES = [
    "dim_competition",
    "dim_event_type",
    "dim_player",
    "dim_season",
    "dim_team",
    "fact_match",
    "fact_player_event",
]


def validate_dw_objective():
    start = time.time()
    hook = PostgresHook(postgres_conn_id="football_postgres")
    conn = hook.get_conn()
    cur = conn.cursor()

    # Confirma que as tabelas-alvo existem
    cur.execute(
        """
        SELECT table_name
        FROM information_schema.tables
        WHERE table_schema = %s
          AND table_name = ANY(%s)
        ORDER BY table_name;
        """,
        (TARGET_SCHEMA, TARGET_TABLES),
    )
    found = [r[0] for r in cur.fetchall()]
    missing = sorted(set(TARGET_TABLES) - set(found))
    if missing:
        raise ValueError(f"Tabelas ausentes no schema '{TARGET_SCHEMA}': {missing}")

    # Contagens por tabela
    counts = {}
    for t in TARGET_TABLES:
        cur.execute(f'SELECT COUNT(*) FROM "{TARGET_SCHEMA}"."{t}";')
        counts[t] = cur.fetchone()[0]

    print("== CONTAGENS POR TABELA (schema football) ==")
    for t in TARGET_TABLES:
        print(f"{TARGET_SCHEMA}.{t}: {counts[t]}")

    # Checks simples (nulos) em chaves comuns, se existirem
    def col_exists(table, col):
        cur.execute(
            """
            SELECT 1
            FROM information_schema.columns
            WHERE table_schema=%s AND table_name=%s AND column_name=%s
            """,
            (TARGET_SCHEMA, table, col),
        )
        return cur.fetchone() is not None

    candidate_null_checks = [
        ("fact_match", "match_id"),
        ("fact_match", "competition_id"),
        ("fact_match", "season_id"),
        ("fact_match", "home_team_id"),
        ("fact_match", "away_team_id"),
        ("fact_player_event", "match_id"),
        ("fact_player_event", "team_id"),
        ("fact_player_event", "player_id"),
        ("fact_player_event", "event_type_id"),
        ("fact_player_event", "event_count"),
    ]

    print("== CHECKS OBJETIVOS (NULLs) ==")
    for table, col in candidate_null_checks:
        if col_exists(table, col):
            cur.execute(f'SELECT COUNT(*) FROM "{TARGET_SCHEMA}"."{table}" WHERE "{col}" IS NULL;')
            n_null = cur.fetchone()[0]
            print(f"NULLs {TARGET_SCHEMA}.{table}.{col}: {n_null}")

    cur.close()
    conn.close()

    elapsed = time.time() - start
    print(f"== TEMPO VALIDACAO (s): {elapsed:.2f} ==")


with DAG(
    dag_id="etl_football_pipeline_real",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["tcc", "etl", "football"],
) as dag:

    run_extract = BashOperator(
        task_id="extract_statsbomb",
        bash_command=f"""
        set -euo pipefail
        cd {PROJECT_DIR}
        set -a
        source {ENV_FILE}
        set +a
        python -u -m etl_pipeline.extract.extract_statsbomb
        """,
    )

    run_transform = BashOperator(
        task_id="transform_run",
        bash_command=f"""
        set -euo pipefail
        cd {PROJECT_DIR}
        set -a
        source {ENV_FILE}
        set +a

        rm -f data/stage/facts/fact_player_event.parquet

        python -u -m etl_pipeline.transform.run_transform
        """,
    )

    run_load = BashOperator(
        task_id="load_to_postgres",
        bash_command=f"""
        set -euo pipefail
        cd {PROJECT_DIR}
        set -a
        source {ENV_FILE}
        set +a
        python -u -m etl_pipeline.load.load_to_postgres
        """,
    )

    validate = PythonOperator(
        task_id="validate_dw_objective",
        python_callable=validate_dw_objective,
    )

    run_extract >> run_transform >> run_load >> validate
