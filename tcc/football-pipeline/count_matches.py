import json
import os

BASE_PATH = "data/raw/matches"

competitions = {
    9: ("Bundesliga", "2023/2024"),
    11: ("La Liga", "2023/2024"),
    43: ("FIFA World Cup", "2022"),
    37: ("UEFA Euro", "2024"),
    72: ("Copa America", "2024"),
}

for comp_id, (name, season) in competitions.items():
    comp_dir = os.path.join(BASE_PATH, str(comp_id))
    if not os.path.exists(comp_dir):
        print(f"{name}: diretório não encontrado")
        continue

    for file in os.listdir(comp_dir):
        if file.endswith(".json"):
            file_path = os.path.join(comp_dir, file)
            with open(file_path, "r", encoding="utf-8") as f:
                matches = json.load(f)
                print(f"{name} ({season}) → {len(matches)} partidas")
