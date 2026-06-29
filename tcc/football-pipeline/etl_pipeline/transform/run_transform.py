# etl_pipeline/transform/run_transform.py
from loguru import logger

from etl_pipeline.transform.build_dimensions import run_dimensions
from etl_pipeline.transform.build_facts import run_facts
from etl_pipeline.transform.normalize_events import main as norm_events
from etl_pipeline.utils.paths import ensure_dirs
from etl_pipeline.transform.build_fact_player_event import build_fact_player_event


if __name__ == "__main__":
    logger.info("== Iniciando Transformação ==")
    ensure_dirs()
    # Normaliza e grava como DATASET particionado em data/stage/facts/fact_event_ds/
    norm_events()
    # Constrói dimensões e fatos lendo do dataset (projeção de colunas)
    run_dimensions()
    run_facts()
    build_fact_player_event()
    logger.success("== Transformação concluída com sucesso ==")
