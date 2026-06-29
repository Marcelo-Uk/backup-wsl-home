import os
import re
from pathlib import Path

import pandas as pd

PROJECT_ROOT = Path(".")
MATCHES_PATH = PROJECT_ROOT / "data" / "raw" / "matches.parquet"
FRAMES_DIR = PROJECT_ROOT / "data" / "raw" / "frames"

# Ajuste aqui para as competições/temporadas da sua Tabela 4.1
FILTER = [
    (9, 27),  # Bundesliga 2015/2016 no seu output
    (9, 281),  # Bundesliga 2023/2024 no seu output
    (11, 27),  # La Liga 2015/2016
    (43, 106),  # FIFA World Cup 2022
    # Adicione aqui as outras linhas que você realmente vai usar na Tabela 4.1
]


def get_frames_match_ids(frames_dir: Path):
    match_ids = set()
    if not frames_dir.exists():
        return match_ids

    # Caso padrão do seu projeto: <match_id>_frames.parquet
    for p in frames_dir.glob("*_frames.parquet"):
        try:
            match_id = int(p.name.split("_")[0])
            match_ids.add(match_id)
        except ValueError:
            pass

    return match_ids


def main():
    if not MATCHES_PATH.exists():
        raise FileNotFoundError(f"Não encontrei {MATCHES_PATH}")

    matches = pd.read_parquet(MATCHES_PATH)

    # Normaliza nomes de colunas comuns
    # (dependendo do seu parquet pode ser match_id, competition_id, season_id)
    required = {"match_id", "competition_id", "season_id"}
    if not required.issubset(set(matches.columns)):
        raise ValueError(
            f"matches.parquet não tem colunas esperadas. Achei: {list(matches.columns)}"
        )

    # Filtra o recorte da Tabela 4.1
    mask = False
    for comp_id, season_id in FILTER:
        mask = mask | (
            (matches["competition_id"] == comp_id) & (matches["season_id"] == season_id)
        )

    recorte = matches[mask].copy()
    total_partidas = recorte["match_id"].nunique()

    frames_match_ids = get_frames_match_ids(FRAMES_DIR)
    com_360 = recorte[recorte["match_id"].isin(frames_match_ids)]["match_id"].nunique()

    perc = (com_360 / total_partidas * 100) if total_partidas else 0.0

    print("Recorte (Tabela 4.1):")
    print(f"Total de partidas: {total_partidas}")
    print(f"Partidas com dados 360 (frames): {com_360}")
    print(f"Percentual com 360: {perc:.2f}%")


if __name__ == "__main__":
    main()
