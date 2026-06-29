import os

from dotenv import load_dotenv

load_dotenv()

RAW_DIR = os.getenv("RAW_DIR", "data/raw")
STAGE_DIR = os.getenv("STAGE_DIR", "data/stage")


def ensure_dirs():
    os.makedirs(RAW_DIR, exist_ok=True)
    os.makedirs(os.path.join(RAW_DIR, "events"), exist_ok=True)
    os.makedirs(os.path.join(RAW_DIR, "lineups"), exist_ok=True)
    os.makedirs(os.path.join(RAW_DIR, "frames"), exist_ok=True)
    os.makedirs(os.path.join(STAGE_DIR, "dimensions"), exist_ok=True)
    os.makedirs(os.path.join(STAGE_DIR, "facts"), exist_ok=True)


def raw_path(*parts):
    return os.path.join(RAW_DIR, *parts)


def stage_path(*parts):
    return os.path.join(STAGE_DIR, *parts)
