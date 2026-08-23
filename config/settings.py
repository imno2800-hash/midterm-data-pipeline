import os
from pathlib import Path

from dotenv import load_dotenv


# ============================================================
# Project Root
# ============================================================

PROJECT_ROOT = Path(__file__).resolve().parent.parent


# ============================================================
# Load Environment Variables
# ============================================================

ENV_FILE = PROJECT_ROOT / ".env"

load_dotenv(ENV_FILE)


# ============================================================
# Helper Functions
# ============================================================

def get_env(name: str, default: str | None = None) -> str:
    """
    Read a required/optional environment variable.
    """
    value = os.getenv(name, default)

    if value is None:
        raise ValueError(
            f"Missing required environment variable: {name}"
        )

    return value


def get_int_env(name: str, default: int) -> int:
    """
    Read an integer environment variable.
    """
    value = os.getenv(name)

    if value is None:
        return default

    try:
        return int(value)
    except ValueError as exc:
        raise ValueError(
            f"Environment variable {name} must be an integer."
        ) from exc


# ============================================================
# MongoDB Configuration
# ============================================================

MONGODB_URI = get_env(
    "MONGODB_URI",
    "mongodb://localhost:27017"
)

MONGODB_DATABASE = get_env(
    "MONGODB_DATABASE",
    "midterm_data_pipeline"
)

MONGODB_RAW_COLLECTION = get_env(
    "MONGODB_RAW_COLLECTION",
    "orders_raw"
)

MONGODB_VALIDATED_COLLECTION = get_env(
    "MONGODB_VALIDATED_COLLECTION",
    "orders_validated"
)

MONGODB_QUARANTINE_COLLECTION = get_env(
    "MONGODB_QUARANTINE_COLLECTION",
    "orders_quarantine"
)


# ============================================================
# File Configuration
# ============================================================

INPUT_FILE = get_env(
    "INPUT_FILE",
    "data/orders_huge_mixed_quality.csv"
)

SAMPLE_FILE = get_env(
    "SAMPLE_FILE",
    "data/samples/orders_sample.csv"
)


# Convert relative paths to absolute project paths
INPUT_FILE_PATH = (
    PROJECT_ROOT / INPUT_FILE
).resolve()

SAMPLE_FILE_PATH = (
    PROJECT_ROOT / SAMPLE_FILE
).resolve()


# ============================================================
# Router Configuration
# ============================================================

SMALL_FILE_THRESHOLD_MB = get_int_env(
    "SMALL_FILE_THRESHOLD_MB",
    200
)


# ============================================================
# Python Batch Configuration
# ============================================================

BATCH_SIZE = get_int_env(
    "BATCH_SIZE",
    5000
)


# ============================================================
# Sample Configuration
# ============================================================

DEFAULT_SAMPLE_ROWS = get_int_env(
    "DEFAULT_SAMPLE_ROWS",
    100000
)


# ============================================================
# Spark Configuration
# ============================================================

SPARK_APP_NAME = get_env(
    "SPARK_APP_NAME",
    "MidtermDataPipeline"
)

SPARK_MASTER = get_env(
    "SPARK_MASTER",
    "local[*]"
)

SPARK_LOG_LEVEL = get_env(
    "SPARK_LOG_LEVEL",
    "WARN"
)


# ============================================================
# CSV Configuration
# ============================================================

ENCODING = get_env(
    "ENCODING",
    "utf-8"
)

CSV_DELIMITER = get_env(
    "CSV_DELIMITER",
    ","
)

# ============================================================
# Spark Connector Configuration
# ============================================================

MONGODB_SPARK_CONNECTOR_VERSION = get_env(
    "MONGODB_SPARK_CONNECTOR_VERSION",
    "10.7.0"
)

MONGODB_SPARK_CONNECTOR_PACKAGE = get_env(
    "MONGODB_SPARK_CONNECTOR_PACKAGE",
    "org.mongodb.spark:mongo-spark-connector_2.12:10.7.0"
)

SPARK_SHUFFLE_PARTITIONS = get_int_env(
    "SPARK_SHUFFLE_PARTITIONS",
    8
)

SPARK_DEFAULT_PARALLELISM = get_int_env(
    "SPARK_DEFAULT_PARALLELISM",
    8
)