# etl_pipeline/transform/build_fact_player_event.py
from __future__ import annotations

from pathlib import Path
from collections import defaultdict

import pandas as pd
import pyarrow.dataset as ds
from loguru import logger

STAGE_FACTS_DIR = Path("data/stage/facts")
STAGE_DIMS_DIR = Path("data/stage/dimensions")

EVENT_DS_PATH = "data/stage/facts/fact_event_ds"  # dataset particionado (enorme)
DIM_EVENT_TYPE_PATH = STAGE_DIMS_DIR / "dim_event_type.parquet"

OUT_FINAL = STAGE_FACTS_DIR / "fact_player_event.parquet"

CAND_TYPE_COL = ["event_type_name", "type", "type_name"]
BATCH_SIZE = 200_000  # ajuste se precisar

def _pick_col(schema_names: set[str], candidates: list[str]) -> str:
    for c in candidates:
        if c in schema_names:
            return c
    raise RuntimeError(f"Nenhuma coluna encontrada entre {candidates}. Ex: {sorted(list(schema_names))[:40]}")

def _load_event_type_map() -> dict[str, int]:
    if not DIM_EVENT_TYPE_PATH.exists():
        raise FileNotFoundError(
            f"Não encontrei {DIM_EVENT_TYPE_PATH}. Rode o build_dimensions antes (run_transform)."
        )

    df = pd.read_parquet(DIM_EVENT_TYPE_PATH)

    # tenta achar colunas de id e nome (robusto)
    cand_id = ["event_type_id", "type_id", "id"]
    cand_name = ["event_type_name", "type_name", "name"]

    id_col = next((c for c in cand_id if c in df.columns), None)
    name_col = next((c for c in cand_name if c in df.columns), None)

    if not id_col or not name_col:
        raise RuntimeError(f"dim_event_type sem colunas esperadas. Colunas: {list(df.columns)}")

    df = df.dropna(subset=[id_col, name_col]).copy()
    df[name_col] = df[name_col].astype(str).str.strip()
    df[id_col] = df[id_col].astype("int64")

    mp = dict(zip(df[name_col], df[id_col]))
    logger.info(f"Mapeamento event_type: {len(mp)} nomes -> ids")
    return mp

def _extract_type_name(x):
    # se vier dict/struct -> pega 'name'; se vier string -> retorna
    if isinstance(x, dict):
        return x.get("name")
    return x

def build_fact_player_event():
    if not Path(EVENT_DS_PATH).exists():
        raise FileNotFoundError(f"Dataset não encontrado: {EVENT_DS_PATH}")

    mp = _load_event_type_map()

    dset = ds.dataset(EVENT_DS_PATH, format="parquet")
    names = {f.name for f in dset.schema}

    type_col = _pick_col(names, CAND_TYPE_COL)

    logger.info(f"Lendo dataset: {EVENT_DS_PATH}")
    logger.info(f"Coluna de tipo usada: {type_col}")

    scanner = dset.scanner(
        columns=["match_id", "team_id", "player_id", type_col],
        batch_size=BATCH_SIZE,
    )

    acc = defaultdict(int)
    batches = 0
    rows = 0

    for batch in scanner.to_batches():
        batches += 1
        rows += batch.num_rows

        df = batch.to_pandas()

        df["event_type_name"] = df[type_col].apply(_extract_type_name)
        df = df.dropna(subset=["match_id", "team_id", "player_id", "event_type_name"]).copy()

        # casts (player_id às vezes vem float)
        df["match_id"] = df["match_id"].astype("int64")
        df["team_id"] = df["team_id"].astype("int64")
        df["player_id"] = df["player_id"].astype("int64")
        df["event_type_name"] = df["event_type_name"].astype(str).str.strip()

        # mapeia nome->id
        df["event_type_id"] = df["event_type_name"].map(mp)
        df = df.dropna(subset=["event_type_id"]).copy()
        df["event_type_id"] = df["event_type_id"].astype("int64")

        grp = df.groupby(["match_id", "team_id", "player_id", "event_type_id"], sort=False).size()

        for (m, t, p, e), cnt in grp.items():
            acc[(m, t, p, e)] += int(cnt)

        if batches % 10 == 0:
            logger.info(f"Batch {batches}: lidas ~{rows:,} linhas | grupos acumulados ~{len(acc):,}")

    out_df = pd.DataFrame(
        [(m, t, p, e, c) for (m, t, p, e), c in acc.items()],
        columns=["match_id", "team_id", "player_id", "event_type_id", "event_count"],
    ).sort_values(["match_id", "team_id", "player_id", "event_type_id"])

    STAGE_FACTS_DIR.mkdir(parents=True, exist_ok=True)
    out_df.to_parquet(OUT_FINAL, index=False)

    logger.success(f"[OK] Gerado: {OUT_FINAL} | linhas={len(out_df):,}")
    return str(OUT_FINAL)

if __name__ == "__main__":
    build_fact_player_event()
