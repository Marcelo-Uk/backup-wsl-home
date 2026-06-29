import pandas as pd

df = pd.read_parquet("data/raw/matches.parquet")

# Competições do estudo (IDs já confirmados no seu output)
competicoes_estudo = {
    9: "Bundesliga",
    11: "La Liga",
    43: "FIFA World Cup",
    37: "UEFA Euro",
    72: "Copa America",
}

df_estudo = df[df["competition_id"].isin(competicoes_estudo.keys())]

resumo = (
    df_estudo.groupby(
        ["competition_id", "season_id", "competition_name", "season_name"]
    )
    .size()
    .reset_index(name="partidas")
    .sort_values(["competition_id", "season_id"])
)

print(resumo)
