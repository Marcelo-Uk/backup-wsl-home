from statsbombpy import sb


def main():
    comps = sb.competitions()
    # Mostrar apenas colunas principais para facilitar leitura
    print(comps[["competition_id", "competition_name", "season_id", "season_name"]])


if __name__ == "__main__":
    main()
