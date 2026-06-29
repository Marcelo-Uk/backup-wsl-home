import os

import pandas as pd
from dotenv import load_dotenv

load_dotenv()

RAW_DIR = os.getenv("RAW_DIR", "data/raw")
STAGE_DIR = os.getenv("STAGE_DIR", "data/stage")


def ensure_dir(path: str):
    os.makedirs(os.path.dirname(path), exist_ok=True)


def read_parquet(path: str) -> pd.DataFrame:
    return pd.read_parquet(path)


def write_parquet(df: pd.DataFrame, path: str):
    ensure_dir(path)
    tmp = path + ".tmp"
    df.to_parquet(tmp, index=False)
    os.replace(tmp, path)


def list_files(folder: str, suffix=".parquet"):
    for root, _, files in os.walk(folder):
        for f in files:
            if f.endswith(suffix):
                yield os.path.join(root, f)
