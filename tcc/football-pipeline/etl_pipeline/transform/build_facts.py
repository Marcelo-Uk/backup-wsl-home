# etl_pipeline/transform/build_facts.py
import os

import pandas as pd
import pyarrow.dataset as ds
from loguru import logger

from etl_pipeline.utils.io import (RAW_DIR, STAGE_DIR, read_parquet,
                                   write_parquet)


def fact_match():
    matches = read_parquet(os.path.join(RAW_DIR, "matches.parquet"))

    cols = [
        "match_id",
        "match_date",
        "competition_id",
        "season_id",
        "home_team_id",
        "home_team_name",
        "away_team_id",
        "away_team_name",
        "home_score",
        "away_score",
        "stadium_id",
        "stadium_name",
    ]
    cols = [c for c in cols if c in matches.columns]
    fm = matches[cols].drop_duplicates().sort_values("match_id")

    if "match_date" in fm.columns:
        fm["match_date"] = pd.to_datetime(fm["match_date"], errors="coerce")

    write_parquet(fm, os.path.join(STAGE_DIR, "facts", "fact_match.parquet"))
    logger.info(f"fact_match -> {len(fm)} linhas")


def fact_event_count_log():
    """Apenas para logar a quantidade total de eventos no dataset particionado."""
    path = os.path.join(STAGE_DIR, "facts", "fact_event_ds")
    if not os.path.isdir(path):
        logger.warning("Dataset fact_event_ds não encontrado.")
        return
    dataset = ds.dataset(path, format="parquet")
    total = dataset.count_rows()
    logger.info(f"fact_event_ds -> {total:,} linhas (dataset particionado)")


def run_facts():
    fact_match()
    fact_event_count_log()  # valida disponibilidade do dataset


if __name__ == "__main__":
    run_facts()
