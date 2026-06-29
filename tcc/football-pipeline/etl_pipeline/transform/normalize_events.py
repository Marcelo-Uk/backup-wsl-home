# etl_pipeline/transform/normalize_events.py
from __future__ import annotations

import gc
import os
import warnings

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from loguru import logger

from etl_pipeline.utils.io import RAW_DIR, STAGE_DIR, list_files, read_parquet

warnings.filterwarnings(
    "ignore", message="Could not infer format.*, falling back to `dateutil`"
)

# Colunas lista [x,y] que viram duas colunas _x/_y
LIST_COLS_2D = [
    "location",
    "pass.end_location",
    "carry.end_location",
    "shot.end_location",
]


def expand_location_cols(df: pd.DataFrame) -> pd.DataFrame:
    """Garante duas colunas (_x, _y) mesmo quando a célula é None, escalar ou lista de 1 elemento."""

    def _to_xy(val):
        if val is None or (isinstance(val, float) and pd.isna(val)):
            return [None, None]
        if isinstance(val, (list, tuple)):
            if len(val) == 0:
                return [None, None]
            if len(val) == 1:
                return [val[0], None]
            return [val[0], val[1]]
        try:
            return [float(val), None]
        except Exception:
            return [None, None]

    for col in LIST_COLS_2D:
        if col in df.columns:
            xy = df[col].apply(_to_xy).apply(pd.Series)
            xy.columns = [f"{col}_x", f"{col}_y"]
            df = df.join(xy)
    return df


def flatten_json_cols(df: pd.DataFrame) -> pd.DataFrame:
    """
    Expande colunas cujo conteúdo contenha dict em pelo menos parte das linhas.
    Linhas não-dict ficam como NaN nas colunas expandidas.
    """
    obj_cols = [c for c in df.columns if df[c].dtype == "object"]
    for c in obj_cols:
        s = df[c]
        dict_mask = s.apply(lambda x: isinstance(x, dict))
        if dict_mask.any():
            try:
                tmp = pd.json_normalize(s[dict_mask])
                tmp.index = s[dict_mask].index
                tmp.columns = [f"{c}.{sub}" for sub in tmp.columns]
                df = df.drop(columns=[c]).join(tmp)
            except Exception:
                # Se falhar a normalização desse campo, mantemos como está
                pass
    return df


def normalize_events(df: pd.DataFrame) -> pd.DataFrame:
    df = flatten_json_cols(df)
    df = expand_location_cols(df)

    # Datas usuais
    for col in ["timestamp", "match_date"]:
        if col in df.columns:
            df[col] = pd.to_datetime(df[col], errors="coerce", utc=False)

    # Padronização de nomes
    df.columns = df.columns.str.replace(" ", "_").str.replace(".", "_").str.lower()
    return df


def _is_unhashable_series(s: pd.Series) -> bool:
    """True se a série contiver elementos não-hasháveis (listas/arrays/dicts)."""
    sample = s.dropna().head(200)
    for x in sample:
        if isinstance(x, (list, tuple, dict, set)) or isinstance(x, np.ndarray):
            return True
    try:
        _ = sample.nunique()
        return False
    except TypeError:
        return True


def main():
    events_dir = os.path.join(RAW_DIR, "events")
    logger.info(f"Lendo arquivos de eventos em {events_dir}")
    files = list(list_files(events_dir))
    if not files:
        raise RuntimeError("Nenhum arquivo em data/raw/events")

    # Saída: DATASET particionado (vários arquivos; schemas podem variar)
    out_dir = os.path.join(STAGE_DIR, "facts", "fact_event_ds")
    os.makedirs(out_dir, exist_ok=True)

    BATCH = 40
    written = 0

    for i in range(0, len(files), BATCH):
        chunk_files = files[i : i + BATCH]
        frames: list[pd.DataFrame] = []

        for f in chunk_files:
            try:
                df = read_parquet(f)
                df = normalize_events(df)
                frames.append(df)
            except Exception as e:
                logger.warning(f"Erro lendo/normalizando {f}: {e}")

        if not frames:
            continue

        batch_df = pd.concat(frames, ignore_index=True)

        # Otimização de memória: 'category' apenas para colunas hasháveis
        for c in batch_df.select_dtypes(include="object").columns:
            if _is_unhashable_series(batch_df[c]):
                continue
            nunique = batch_df[c].nunique(dropna=True)
            if 0 < nunique < 5000:
                try:
                    batch_df[c] = batch_df[c].astype("category")
                except Exception:
                    pass

        table = pa.Table.from_pandas(batch_df, preserve_index=False)
        pq.write_to_dataset(table, root_path=out_dir)

        written += table.num_rows
        logger.info(f"Lote {i//BATCH + 1}: +{table.num_rows:,} (acum: {written:,})")

        del frames, batch_df, table
        gc.collect()

    open(os.path.join(out_dir, "_SUCCESS"), "w").close()
    logger.success(
        f"Dataset de eventos gravado em {out_dir} (total ~{written:,} linhas)"
    )


if __name__ == "__main__":
    main()
