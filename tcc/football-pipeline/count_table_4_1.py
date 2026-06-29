from pathlib import Path

import pandas as pd

PATH = Path("./data/raw/matches.parquet")  # se precisar, trocamos depois

df = pd.read_parquet(PATH)


def pick_col(cands):
    for c in cands:
        if c in df.columns:
            return c
    return None


col_comp = pick_col(["competition_id", "comp_id", "competition"])
col_season = pick_col(["season_id", "season"])
col_match = pick_col(["match_id", "id", "game_id"])

if not col_comp or not col_season or not col_match:
    raise SystemExit(
        "Não achei as colunas necessárias.\n"
        f"competition: {col_comp}\nseason: {col_season}\nmatch: {col_match}\n"
        f"Colunas disponíveis: {list(df.columns)}"
    )

# Nome (opcional)
col_comp_name = pick_col(["competition_name", "competition"])
col_season_name = pick_col(["season_name", "season"])

# 360 (opcional)
col_360 = pick_col(
    [
        "has_360_data",
        "has_360",
        "has_threesixty",
        "has_three_sixty",
        "three_sixty_available",
    ]
)

group_cols = [col_comp, col_season]
if col_comp_name and col_comp_name not in group_cols:
    group_cols.append(col_comp_name)
if col_season_name and col_season_name not in group_cols:
    group_cols.append(col_season_name)

out = df.groupby(group_cols)[col_match].nunique().reset_index(name="partidas")

if col_360:
    tmp = df.copy()
    tmp[col_360] = tmp[col_360].astype(bool)
    out_360 = (
        tmp[tmp[col_360]]
        .groupby(group_cols)[col_match]
        .nunique()
        .reset_index(name="partidas_com_360")
    )
    out = out.merge(out_360, on=group_cols, how="left")
    out["partidas_com_360"] = out["partidas_com_360"].fillna(0).astype(int)
    out["perc_360"] = (out["partidas_com_360"] / out["partidas"] * 100).round(2)
else:
    out["partidas_com_360"] = ""
    out["perc_360"] = ""

out = out.sort_values("partidas", ascending=False)

print(out.to_string(index=False))
