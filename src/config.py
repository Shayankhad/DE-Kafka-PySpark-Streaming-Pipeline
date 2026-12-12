"""Centralized paths and Kafka/Spark configuration."""

import os
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]

DATA_DIR = PROJECT_ROOT / "data"
PARQUETS_DIR = PROJECT_ROOT / "parquets"
CHECKPOINTS_DIR = PROJECT_ROOT / "checkpoints"
OUTPUTS_DIR = PROJECT_ROOT / "outputs"
FIGURES_DIR = OUTPUTS_DIR / "figures"
JARS_DIR = PROJECT_ROOT / "jars"

ZOMATO_CSV = DATA_DIR / "zomato.csv"
HISTORICAL_DATA_JSON = DATA_DIR / "historical_data.json"

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "localhost:9092")
TOPIC_ORDER = os.getenv("KAFKA_TOPIC", "ashpaz.order")
TOPIC_VALID = "ashpaz.valid"
TOPIC_ERROR_LOG = "ashpaz.error_log"
TOPIC_FRAUD_ALERTS = "ashpaz.fraud_alerts"


def ensure_dirs() -> None:
    """Create local runtime directories if they do not exist."""
    for directory in (DATA_DIR, PARQUETS_DIR, CHECKPOINTS_DIR, FIGURES_DIR):
        directory.mkdir(parents=True, exist_ok=True)
