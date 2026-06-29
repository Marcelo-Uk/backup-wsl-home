# etl_pipeline/transform/build_dimensions.py
from __future__ import annotations

import os
import re

import pandas as pd
from loguru import logger

from etl_pipeline.utils.io import (RAW_DIR, STAGE_DIR, list_files,
                                   read_parquet, write_parquet)

# ============================================================
# Utilitários leves


def _safe_read_parquet_cols(path: str, columns: list[str]) -> pd.DataFrame:
    """Lê só algumas colunas se possível; senão, cai para ler tudo."""
    try:
        return pd.read_parquet(path, columns=columns)
    except Exception:
        return pd.read_parquet(path)


def _collect_dict_pairs_from_series(
    s: pd.Series,
    prefer_keys: list[tuple[str, str]],
    rename_to: tuple[str, str],
) -> pd.DataFrame:
    """
    Normaliza uma série que contém dicts em parte das linhas e retorna
    duas colunas (id, name). Linhas não-dict são ignoradas aqui.
    """
    s = s.dropna()
    if s.empty:
        return pd.DataFrame(columns=list(rename_to))
    mask = s.apply(lambda x: isinstance(x, dict))
    if not mask.any():
        return pd.DataFrame(columns=list(rename_to))
    ex = pd.json_normalize(s[mask])
    for a, b in prefer_keys:
        if {a, b}.issubset(ex.columns):
            out = ex[[a, b]].dropna().drop_duplicates()
            out.columns = list(rename_to)
            return out
    return pd.DataFrame(columns=list(rename_to))


# ============================================================
# Dimensões independentes de events


def dim_competition():
    df = read_parquet(os.path.join(RAW_DIR, "competitions.parquet"))
    keep = [c for c in ["competition_id", "competition_name"] if c in df.columns]
    out = (
        df[keep].drop_duplicates().sort_values(keep[0])
        if keep
        else pd.DataFrame(columns=["competition_id", "competition_name"])
    )
    write_parquet(out, os.path.join(STAGE_DIR, "dimensions", "dim_competition.parquet"))
    logger.info(f"dim_competition -> {len(out)} linhas")


def dim_season():
    df = read_parquet(os.path.join(RAW_DIR, "competitions.parquet"))
    keep = [
        c for c in ["season_id", "season_name", "competition_id"] if c in df.columns
    ]
    out = (
        df[keep].drop_duplicates().sort_values(keep)
        if keep
        else pd.DataFrame(columns=["season_id", "season_name", "competition_id"])
    )
    write_parquet(out, os.path.join(STAGE_DIR, "dimensions", "dim_season.parquet"))
    logger.info(f"dim_season -> {len(out)} linhas")


# ============================================================
# TIME: mapa id->nome (de matches e lineups) + IDs vindos dos events


def _team_map_from_lineups(lineups_dir: str) -> dict:
    mp: dict = {}
    if not os.path.isdir(lineups_dir):
        return mp
    for fn in os.listdir(lineups_dir):
        if fn.endswith(".parquet"):
            lu = read_parquet(os.path.join(lineups_dir, fn))
            if "team_id" in lu.columns and "team_name" in lu.columns:
                for tid, tnm in (
                    lu[["team_id", "team_name"]]
                    .dropna()
                    .drop_duplicates()
                    .itertuples(index=False)
                ):
                    mp[tid] = tnm
    return mp


def _team_map_from_matches(matches: pd.DataFrame) -> dict:
    mp: dict = {}
    # caso flatten
    for a, b in [
        ("home_team_id", "home_team_name"),
        ("away_team_id", "away_team_name"),
    ]:
        if {a, b}.issubset(matches.columns):
            for tid, tnm in (
                matches[[a, b]].dropna().drop_duplicates().itertuples(index=False)
            ):
                mp[tid] = tnm
    # caso dict (home_team/away_team)
    for side in ["home_team", "away_team"]:
        if side in matches.columns:
            try:
                ex = pd.json_normalize(matches[side].dropna())
            except Exception:
                ex = pd.DataFrame()
            for a, b in [("id", "name"), (f"{side}_id", f"{side}_name")]:
                if {a, b}.issubset(ex.columns):
                    for tid, tnm in (
                        ex[[a, b]].dropna().drop_duplicates().itertuples(index=False)
                    ):
                        mp[tid] = tnm
                    break
    return mp


def dim_team(lineups_dir: str):
    # 1) mapa id->nome via lineups + matches
    team_map: dict = {}
    team_map.update(_team_map_from_lineups(lineups_dir))

    matches_path = os.path.join(RAW_DIR, "matches.parquet")
    if os.path.exists(matches_path):
        matches = read_parquet(matches_path)
        team_map.update(_team_map_from_matches(matches))

    # 2) coletar TODOS os IDs dos events brutos
    events_dir = os.path.join(RAW_DIR, "events")
    team_ids: set = set()
    if os.path.isdir(events_dir):
        files = list(list_files(events_dir))
        for i, f in enumerate(files, 1):
            try:
                df = _safe_read_parquet_cols(
                    f,
                    columns=[
                        "team_id",
                        "team",
                        "possession_team_id",
                        "possession_team",
                    ],
                )
            except Exception:
                continue

            # IDs já flat
            for col in ["team_id", "possession_team_id"]:
                if col in df.columns:
                    team_ids.update(df[col].dropna().unique().tolist())

            # colunas possivelmente dict ou id
            for col in ["team", "possession_team"]:
                if col not in df.columns:
                    continue
                # 2.1) se dict -> extrai id/name e atualiza mapa e ids
                pairs = _collect_dict_pairs_from_series(
                    df[col],
                    prefer_keys=[("id", "name"), (f"{col}_id", f"{col}_name")],
                    rename_to=("team_id", "team_name"),
                )
                if not pairs.empty:
                    for tid, tnm in pairs.itertuples(index=False):
                        team_ids.add(tid)
                        if pd.notna(tnm):
                            team_map[tid] = tnm
                else:
                    # 2.2) se for escalar numérico (id)
                    scalars = df[col].dropna()
                    # tenta converter para int de forma robusta
                    try:
                        ids = (
                            pd.to_numeric(scalars, errors="coerce")
                            .dropna()
                            .astype(int)
                            .unique()
                            .tolist()
                        )
                        team_ids.update(ids)
                    except Exception:
                        pass

            if i % 200 == 0:
                logger.info(
                    f"[dim_team] varridos {i}/{len(files)} arquivos de eventos..."
                )

    # 3) construir dimensão
    if not team_ids and not team_map:
        out = pd.DataFrame(columns=["team_id", "team_name"])
    else:
        ids_sorted = sorted(team_ids or team_map.keys())
        names = [team_map.get(tid, pd.NA) for tid in ids_sorted]
        out = pd.DataFrame({"team_id": ids_sorted, "team_name": names})

    write_parquet(out, os.path.join(STAGE_DIR, "dimensions", "dim_team.parquet"))
    logger.info(f"dim_team -> {len(out)} linhas")


# ============================================================
# TIPO DE EVENTO: aceitar dict, string/categoria ou id numérico


def dim_event_type():
    events_dir = os.path.join(RAW_DIR, "events")
    outp = os.path.join(STAGE_DIR, "dimensions", "dim_event_type.parquet")

    if not os.path.isdir(events_dir):
        write_parquet(pd.DataFrame(columns=["event_type_id", "event_type_name"]), outp)
        logger.info("dim_event_type -> 0 linhas (sem diretório de events)")
        return

    pair_set: set[tuple] = set()  # (id, name)
    names_only: set[str] = set()
    ids_only: set[int] = set()

    files = list(list_files(events_dir))
    for i, f in enumerate(files, 1):
        try:
            df = _safe_read_parquet_cols(f, columns=["type"])
        except Exception:
            continue
        if "type" not in df.columns:
            continue

        s = df["type"].dropna()
        if s.empty:
            continue

        # 1) se for dict em parte das linhas
        dict_mask = s.apply(lambda x: isinstance(x, dict))
        if dict_mask.any():
            ex = pd.json_normalize(s[dict_mask])
            # pares comuns dentro do dict
            for a, b in [("id", "name"), ("type_id", "type_name")]:
                if {a, b}.issubset(ex.columns):
                    base = ex[[a, b]].dropna().drop_duplicates()
                    for tid, tnm in base.itertuples(index=False):
                        pair_set.add((int(tid), str(tnm)))
                    break

        # 2) linhas não-dict → podem ser strings/categorias ou ids
        rest = s[~dict_mask] if dict_mask.any() else s
        if not rest.empty:
            # strings/categorias
            as_str = rest[rest.map(lambda x: isinstance(x, str))]
            names_only.update(as_str.unique().tolist())
            # ids numéricos
            try:
                as_num = pd.to_numeric(rest, errors="coerce").dropna().astype(int)
                ids_only.update(as_num.unique().tolist())
            except Exception:
                pass

        if i % 200 == 0:
            logger.info(
                f"[dim_event_type] varridos {i}/{len(files)} arquivos de eventos..."
            )

    # 3) montar a dimensão final
    if pair_set:
        # usa os pares id/nome existentes
        df_pairs = pd.DataFrame(
            sorted(pair_set), columns=["event_type_id", "event_type_name"]
        )
        # adicionar nomes que só apareceram como string (sem id) com ids sintéticos
        extra_names = sorted(
            n for n in names_only if n not in set(df_pairs["event_type_name"])
        )
        if extra_names:
            start = (df_pairs["event_type_id"].max() or 0) + 1
            df_extra = pd.DataFrame(
                {
                    "event_type_id": list(range(start, start + len(extra_names))),
                    "event_type_name": extra_names,
                }
            )
            out = pd.concat([df_pairs, df_extra], ignore_index=True)
        else:
            out = df_pairs
    elif names_only:
        # só nomes → cria ids estáveis por ordenação
        names = sorted(names_only)
        out = pd.DataFrame(
            {"event_type_id": list(range(1, len(names) + 1)), "event_type_name": names}
        )
    elif ids_only:
        # só ids numéricos (raro) → sem nome
        out = pd.DataFrame(
            {
                "event_type_id": sorted(ids_only),
                "event_type_name": [pd.NA] * len(ids_only),
            }
        )
    else:
        out = pd.DataFrame(columns=["event_type_id", "event_type_name"])

    write_parquet(out, outp)
    logger.info(f"dim_event_type -> {len(out)} linhas")


# ============================================================


def dim_player(lineups_dir: str):
    stacks = []
    if os.path.isdir(lineups_dir):
        for fn in os.listdir(lineups_dir):
            if fn.endswith(".parquet"):
                lu = read_parquet(os.path.join(lineups_dir, fn))
                cols = [
                    c
                    for c in [
                        "player_id",
                        "player_name",
                        "team_id",
                        "team_name",
                        "position_id",
                        "position_name",
                    ]
                    if c in lu.columns
                ]
                if cols:
                    stacks.append(lu[cols].drop_duplicates())

    players = (
        pd.concat(stacks, ignore_index=True)
        if stacks
        else pd.DataFrame(
            columns=[
                "player_id",
                "player_name",
                "team_id",
                "team_name",
                "position_id",
                "position_name",
            ]
        )
    )

    # =========================
    # FIX: garantir player_id único
    # =========================

    if not players.empty:
        # normaliza tipos
        players["player_id"] = pd.to_numeric(players["player_id"], errors="coerce")
        players = players.dropna(subset=["player_id"])
        players["player_id"] = players["player_id"].astype(int)

        # cria um score para escolher a "melhor" linha por player_id
        # (mais campos preenchidos ganha)
        score_cols = ["player_name", "team_id", "team_name", "position_id", "position_name"]
        players["_score"] = 0
        for c in score_cols:
            if c in players.columns:
                players["_score"] += players[c].notna().astype(int)

        # ordena para manter a melhor linha por id
        players = players.sort_values(
            by=["player_id", "_score"],
            ascending=[True, False],
            kind="mergesort",  # estável
        )

        # dedup FINAL por player_id
        players = players.drop_duplicates(subset=["player_id"], keep="first")

        # limpa col auxiliar
        players = players.drop(columns=["_score"])

        # ordena bonitinho
        players = players.sort_values("player_id").reset_index(drop=True)

    write_parquet(players, os.path.join(STAGE_DIR, "dimensions", "dim_player.parquet"))
    logger.info(f"dim_player -> {len(players)} linhas")


def run_dimensions():
    dim_competition()
    dim_season()
    dim_team(os.path.join(RAW_DIR, "lineups"))
    dim_player(os.path.join(RAW_DIR, "lineups"))
    dim_event_type()


if __name__ == "__main__":
    run_dimensions()
