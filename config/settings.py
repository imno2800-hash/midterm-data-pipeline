import os
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = BASE_DIR / "data"
REPORTS_DIR = BASE_DIR / "reports"
REPORTS_DIR.mkdir(exist_ok=True)

MONGODB_URI = os.getenv("MONGODB_URI", "mongodb://localhost:27017")
MONGODB_DATABASE = os.getenv("MONGODB_DATABASE", "midterm_data_pipeline")
RAW_COLLECTION = "orders_raw"
VALIDATED_COLLECTION = "orders_validated"
QUARANTINE_COLLECTION = "orders_quarantine"
METADATA_COLLECTION = "pipeline_metadata"

SMALL_FILE_THRESHOLD_MB = float(os.getenv("SMALL_FILE_THRESHOLD_MB", "200"))
BATCH_SIZE = int(os.getenv("BATCH_SIZE", "10000"))

SPARK_MASTER = os.getenv("SPARK_MASTER", "local[*]")
SPARK_APP_NAME = "midterm-data-pipeline"
SPARK_LOG_LEVEL = "ERROR"
SPARK_SHUFFLE_PARTITIONS = int(os.getenv("SPARK_SHUFFLE_PARTITIONS", "8"))
SPARK_DEFAULT_PARALLELISM = int(os.getenv("SPARK_DEFAULT_PARALLELISM", "8"))
MONGODB_SPARK_CONNECTOR = "org.mongodb.spark:mongo-spark-connector_2.12:10.4.1"

INPUT_FILE_PATH = DATA_DIR / os.getenv("INPUT_FILE_NAME", "orders_huge_mixed_quality.csv")


# ---------------- API Settings ----------------
API_HOST = os.getenv("API_HOST", "0.0.0.0")
API_PORT = int(os.getenv("API_PORT", "8000"))