-- Cria o schema
CREATE SCHEMA IF NOT EXISTS football;

-- Dimensões
CREATE TABLE IF NOT EXISTS football.dim_competition (
  competition_id   INT PRIMARY KEY,
  competition_name TEXT NOT NULL
);

-- PK composta: mesma season_id pode existir em várias competições
CREATE TABLE IF NOT EXISTS football.dim_season (
  competition_id   INT NOT NULL REFERENCES football.dim_competition(competition_id),
  season_id        INT NOT NULL,
  season_name      TEXT,
  PRIMARY KEY (competition_id, season_id)
);

CREATE TABLE IF NOT EXISTS football.dim_team (
  team_id   INT PRIMARY KEY,
  team_name TEXT
);

CREATE TABLE IF NOT EXISTS football.dim_player (
  player_id     INT PRIMARY KEY,
  player_name   TEXT,
  team_id       INT REFERENCES football.dim_team(team_id),
  position_id   INT,
  position_name TEXT
);

CREATE TABLE IF NOT EXISTS football.dim_event_type (
  event_type_id   INT PRIMARY KEY,
  event_type_name TEXT
);

-- Fato
CREATE TABLE IF NOT EXISTS football.fact_match (
  match_id        BIGINT PRIMARY KEY,
  competition_id  INT NOT NULL REFERENCES football.dim_competition(competition_id),
  season_id       INT NOT NULL,
  match_date      DATE,
  home_team_id    INT REFERENCES football.dim_team(team_id),
  away_team_id    INT REFERENCES football.dim_team(team_id),
  FOREIGN KEY (competition_id, season_id)
    REFERENCES football.dim_season(competition_id, season_id)
);

-- Índices úteis
CREATE INDEX IF NOT EXISTS idx_fact_match_competition ON football.fact_match(competition_id);
CREATE INDEX IF NOT EXISTS idx_fact_match_season      ON football.fact_match(season_id);
CREATE INDEX IF NOT EXISTS idx_fact_match_home_team   ON football.fact_match(home_team_id);
CREATE INDEX IF NOT EXISTS idx_fact_match_away_team   ON football.fact_match(away_team_id);

-- ============================================================
-- FACT: eventos agregados por jogador e tipo
-- ============================================================

CREATE TABLE IF NOT EXISTS football.fact_player_event (
    match_id       BIGINT NOT NULL,
    team_id        BIGINT NOT NULL,
    player_id      BIGINT NOT NULL,
    event_type_id  BIGINT NOT NULL,
    event_count    INTEGER NOT NULL,

    CONSTRAINT pk_fact_player_event
        PRIMARY KEY (match_id, team_id, player_id, event_type_id),

    CONSTRAINT fk_fpe_match
        FOREIGN KEY (match_id)
        REFERENCES football.fact_match (match_id),

    CONSTRAINT fk_fpe_team
        FOREIGN KEY (team_id)
        REFERENCES football.dim_team (team_id),

    CONSTRAINT fk_fpe_player
        FOREIGN KEY (player_id)
        REFERENCES football.dim_player (player_id),

    CONSTRAINT fk_fpe_event_type
        FOREIGN KEY (event_type_id)
        REFERENCES football.dim_event_type (event_type_id)
);

-- Índices úteis para consultas/dashboards
CREATE INDEX IF NOT EXISTS ix_fpe_match  ON football.fact_player_event (match_id);
CREATE INDEX IF NOT EXISTS ix_fpe_player ON football.fact_player_event (player_id);
CREATE INDEX IF NOT EXISTS ix_fpe_team   ON football.fact_player_event (team_id);
CREATE INDEX IF NOT EXISTS ix_fpe_event  ON football.fact_player_event (event_type_id);
