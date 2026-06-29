"""
Extrai dados abertos da StatsBomb e salva em data/raw.

Uso:
  python etl_pipeline/extract/extract_statsbomb.py                # extrai tudo
  python etl_pipeline/extract/extract_statsbomb.py 43:3 2:44 ...  # lista de pares comp:season
"""

from __future__ import annotations

import os
import sys

import pandas as pd
from loguru import logger
from statsbombpy import sb

from etl_pipeline.utils.paths import ensure_dirs, raw_path

import warnings
from statsbombpy.api_client import NoAuthWarning

# Se não quiser “poluir” o log com esse aviso:
warnings.filterwarnings("ignore", category=NoAuthWarning)

ENABLE_FRAMES = os.getenv("ENABLE_FRAMES", "0").strip().lower() in {"1", "true", "yes", "y"}

# ---------------------------------------------------------------------------


def save_parquet(df: pd.DataFrame, path: str):
    """Salva DataFrame em parquet com overwrite seguro."""
    tmp = path + ".tmp"
    df.to_parquet(tmp, index=False)
    os.replace(tmp, path)


def extract_competitions() -> pd.DataFrame:
    logger.info("Baixando lista de competições...")
    comps = sb.competitions()
    save_parquet(comps, raw_path("competitions.parquet"))
    return comps


def extract_matches(
    comps: pd.DataFrame, filter_pairs: list[tuple[int, int]] | None = None
) -> pd.DataFrame:
    logger.info("Baixando partidas...")
    all_matches = []
    for _, row in comps.iterrows():
        pair = (int(row.competition_id), int(row.season_id))
        if filter_pairs and pair not in filter_pairs:
            continue
        try:
            matches = sb.matches(competition_id=pair[0], season_id=pair[1])
            matches["competition_id"] = pair[0]
            matches["season_id"] = pair[1]
            all_matches.append(matches)
            logger.debug(f"{pair} -> {len(matches)} partidas")
        except Exception as e:
            logger.warning(f"Falha ao obter matches para {pair}: {e}")
    if not all_matches:
        raise RuntimeError("Nenhuma partida encontrada.")
    matches_df = pd.concat(all_matches, ignore_index=True)
    save_parquet(matches_df, raw_path("matches.parquet"))
    return matches_df


def extract_per_match(matches_df: pd.DataFrame):
    logger.info("Extraindo events/lineups/frames por partida...")

    ok_frames = 0
    missing_frames = 0
    errors_frames = 0

    for match_id in matches_df.match_id.unique():
        # EVENTS
        events_file = raw_path("events", f"{match_id}_events.parquet")
        if not os.path.exists(events_file):
            try:
                events = sb.events(match_id=match_id)
                save_parquet(events, events_file)
                logger.debug(f"events OK match_id={match_id} ({len(events)})")
            except Exception as e:
                logger.error(f"Erro events {match_id}: {e}")
        # LINEUPS
        lineups_file = raw_path("lineups", f"{match_id}_lineups.parquet")
        if not os.path.exists(lineups_file):
            try:
                lineups = sb.lineups(match_id=match_id)
                # lineups retorna dict {team_name: df}; vamos empilhar
                frames = []
                for team, df in lineups.items():
                    df = df.copy()
                    df["team_name"] = team
                    df["match_id"] = match_id
                    frames.append(df)
                if frames:
                    lineups_df = pd.concat(frames, ignore_index=True)
                    save_parquet(lineups_df, lineups_file)
                    logger.debug(f"lineups OK match_id={match_id} ({len(lineups_df)})")
            except Exception as e:
                logger.error(f"Erro lineups {match_id}: {e}")
        # FRAMES (freeze frames 360) - nem todos têm
        # FRAMES (freeze frames 360) - opcional e nem todos os jogos têm
        frames_file = raw_path("frames", f"{match_id}_frames.parquet")

        # Contadores (crie antes do for match_id...): ok_frames = 0; missing_frames = 0; errors_frames = 0
        if ENABLE_FRAMES and not os.path.exists(frames_file):
            try:
                if hasattr(sb, "frames"):
                    frames_df = sb.frames(match_id=match_id)

                    if frames_df is not None and len(frames_df):
                        save_parquet(frames_df, frames_file)
                        ok_frames += 1
                        logger.debug(f"frames OK match_id={match_id} ({len(frames_df)})")
                    else:
                        # sem conteúdo
                        missing_frames += 1
                else:
                    # função não existe nessa versão
                    missing_frames += 1
            except Exception as e:
                # 404 é normal -> não spammar log
                msg = str(e)
                if "404" in msg or "Not Found" in msg:
                    missing_frames += 1
                else:
                    errors_frames += 1
                    logger.warning(f"Erro frames (não-404) match_id={match_id}: {e}")

    if ENABLE_FRAMES:
        logger.info(f"Frames 360: {ok_frames} com frames, {missing_frames} sem frames (404/ausente), {errors_frames} erros não-404.")
    else:
        logger.info("Frames 360 desabilitados (ENABLE_FRAMES=0).")



def parse_args_pairs(args):
    """
    Converte lista de strings 'comp:season' em lista de tuplas.
    Exemplo: ["43:3", "2:44"] -> [(43,3),(2,44)]
    """
    pairs = []
    for a in args:
        try:
            c, s = a.split(":")
            pairs.append((int(c), int(s)))
        except ValueError:
            logger.error(f"Formato inválido para par '{a}' (use comp:season).")
            sys.exit(1)
    return pairs


def main():
    ensure_dirs()
    # Filtro opcional via argumentos
    filter_pairs = parse_args_pairs(sys.argv[1:]) if len(sys.argv) > 1 else None

    comps = extract_competitions()
    matches_df = extract_matches(comps, filter_pairs=filter_pairs)
    extract_per_match(matches_df)
    logger.success("Extração concluída com sucesso.")


if __name__ == "__main__":
    main()
