# etl_pipeline/load/load_to_postgres.py
from __future__ import annotations

import io
import os
import sys

import pandas as pd
import psycopg2
from loguru import logger

# Raiz do projeto (permite sobrescrever com DATA_ROOT se quiser)
BASE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DEFAULT_ROOT = os.path.dirname(BASE)
ROOT = os.environ.get("DATA_ROOT", DEFAULT_ROOT)

STAGE_DIM = os.path.join(ROOT, "data", "stage", "dimensions")
STAGE_FACT = os.path.join(ROOT, "data", "stage", "facts")

# Credenciais do Postgres por variável de ambiente
PG = dict(
    host=os.environ.get("PGHOST", "localhost"),
    port=int(os.environ.get("PGPORT", "5432")),
    user=os.environ.get("PGUSER", "postgres"),
    password=os.environ.get("PGPASSWORD", "postgres"),
    db=os.environ.get("PGDATABASE", "football"),
)

# Parquets esperados (ordem importa; Python preserva ordem do dict)
TABLES = {
    "football.dim_competition": os.path.join(STAGE_DIM, "dim_competition.parquet"),
    "football.dim_season": os.path.join(STAGE_DIM, "dim_season.parquet"),
    "football.dim_team": os.path.join(STAGE_DIM, "dim_team.parquet"),
    "football.dim_player": os.path.join(STAGE_DIM, "dim_player.parquet"),
    "football.dim_event_type": os.path.join(STAGE_DIM, "dim_event_type.parquet"),
    "football.fact_match": os.path.join(STAGE_FACT, "fact_match.parquet"),
    # ✅ NOVA FATO (agregada por jogador/tipo de evento)
    "football.fact_player_event": os.path.join(STAGE_FACT, "fact_player_event.parquet"),
}

# Renomes leves caso os parquets tenham nomes diferentes
RENAMES = {
    "football.dim_competition": {"competition": "competition_name"},
    "football.fact_match": {
        "home_team": "home_team_id",
        "away_team": "away_team_id",
        "date": "match_date",
    },
    # (não precisa de renome para fact_player_event se suas colunas já vieram corretas)
}


def df_clean_types(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    df = df.where(pd.notnull(df), None)
    for c in df.columns:
        s = df[c]
        # converte datetime -> date (pro COPY não reclamar)
        if hasattr(s, "dt") and str(s.dtype).startswith("datetime"):
            try:
                df[c] = pd.to_datetime(s, errors="coerce").dt.date
            except Exception:
                pass
    return df


def copy_df(conn, df: pd.DataFrame, table: str):
    if df.empty:
        logger.info(f"{table}: nada para carregar (0 linhas).")
        return

    df = df_clean_types(df)
    cols = list(df.columns)

    # CSV em memória (sem header) + COPY explícito
    buf = io.StringIO()
    df.to_csv(buf, index=False, header=False)
    buf.seek(0)

    cols_ident = ", ".join([f'"{c}"' for c in cols])
    copy_sql = f"COPY {table} ({cols_ident}) FROM STDIN WITH (FORMAT csv, DELIMITER ',', NULL '');"

    with conn.cursor() as cur:
        # limpa a tabela respeitando FKs
        cur.execute(f"TRUNCATE TABLE {table} RESTART IDENTITY CASCADE;")
        buf.seek(0)
        cur.copy_expert(copy_sql, buf)

    conn.commit()
    logger.info(f"{table}: carregado {len(df):,} linhas.")


def ensure_database():
    try:
        return psycopg2.connect(
            host=PG["host"],
            port=PG["port"],
            user=PG["user"],
            password=PG["password"],
            dbname=PG["db"],
        )
    except Exception:
        logger.error(
            f"Não conectou ao banco '{PG['db']}'. "
            f"Crie-o antes: createdb -h {PG['host']} -p {PG['port']} -U {PG['user']} {PG['db']}"
        )
        raise


def run_schema(conn):
    # ✅ conforme você disse: fica em /load/schema.sql (dentro de etl_pipeline/load/schema.sql)
    schema_path = os.path.join(BASE, "load", "schema.sql")
    with open(schema_path, "r", encoding="utf-8") as f:
        sql = f.read()
    with conn.cursor() as cur:
        cur.execute(sql)
    conn.commit()
    logger.info("Schema aplicado/validado.")


def load_table(conn, table: str, parquet_path: str):
    if not os.path.exists(parquet_path):
        logger.warning(f"{table}: parquet não encontrado em {parquet_path}")
        return

    df = pd.read_parquet(parquet_path)
    df.columns = [c.strip().lower().replace(" ", "_") for c in df.columns]

    if table in RENAMES:
        df = df.rename(columns=RENAMES[table])

    wanted_cols = {
        "football.dim_competition": ["competition_id", "competition_name"],
        "football.dim_season": ["competition_id", "season_id", "season_name"],
        "football.dim_team": ["team_id", "team_name"],
        "football.dim_player": [
            "player_id",
            "player_name",
            "team_id",
            "position_id",
            "position_name",
        ],
        "football.dim_event_type": ["event_type_id", "event_type_name"],
        "football.fact_match": [
            "match_id",
            "competition_id",
            "season_id",
            "match_date",
            "home_team_id",
            "away_team_id",
        ],
        # ✅ NOVA FATO
        "football.fact_player_event": [
            "match_id",
            "team_id",
            "player_id",
            "event_type_id",
            "event_count",
        ],
    }[table]

    # garante que todas as colunas existam
    for c in wanted_cols:
        if c not in df.columns:
            df[c] = None

    df = df[wanted_cols]

    copy_df(conn, df, table)


def main():
    logger.info(f"Conectando ao Postgres: {PG}")
    conn = ensure_database()
    try:
        run_schema(conn)
        for table, path in TABLES.items():
            load_table(conn, table, path)
    finally:
        conn.close()
    logger.success("Carga concluída.")


if __name__ == "__main__":
    sys.exit(main())
