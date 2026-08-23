import argparse
import time
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StringType,
    StructField,
    StructType,
)

from config.settings import (
    MONGODB_DATABASE,
    MONGODB_RAW_COLLECTION,
    MONGODB_SPARK_CONNECTOR_PACKAGE,
    MONGODB_URI,
    SPARK_APP_NAME,
    SPARK_DEFAULT_PARALLELISM,
    SPARK_LOG_LEVEL,
    SPARK_MASTER,
    SPARK_SHUFFLE_PARTITIONS,
)


def create_spark_session() -> SparkSession:
    """Create the SparkSession."""

    spark = (
        SparkSession.builder
        .appName(SPARK_APP_NAME)
        .master(SPARK_MASTER)
        .config(
            "spark.jars.packages",
            MONGODB_SPARK_CONNECTOR_PACKAGE,
        )
        .config(
            "spark.sql.shuffle.partitions",
            str(SPARK_SHUFFLE_PARTITIONS),
        )
        .config(
            "spark.default.parallelism",
            str(SPARK_DEFAULT_PARALLELISM),
        )
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel(
        SPARK_LOG_LEVEL
    )

    return spark


def build_raw_schema() -> StructType:
    """
    Explicit schema for the raw CSV.

    Raw fields remain strings because
    normalization happens later.
    """

    return StructType([
        StructField("order_id", StringType(), True),
        StructField("order_date", StringType(), True),
        StructField("status", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("customer_name", StringType(), True),
        StructField("customer_phone", StringType(), True),
        StructField("customer_email", StringType(), True),
        StructField("city", StringType(), True),
        StructField("district", StringType(), True),
        StructField("delivery_type", StringType(), True),
        StructField("delivery_cost", StringType(), True),
        StructField("payment_method", StringType(), True),
        StructField("payment_status", StringType(), True),
        StructField("payment_amount", StringType(), True),
        StructField("currency", StringType(), True),
        StructField("total_amount", StringType(), True),
        StructField("items_json", StringType(), True),
    ])


def load_large_csv_to_raw(
    file_path: Path,
    id_run: str,
    collection_name: str = MONGODB_RAW_COLLECTION,
) -> dict:

    if not file_path.exists():
        raise FileNotFoundError(
            f"Input file does not exist: {file_path}"
        )

    spark = create_spark_session()

    start_time = time.perf_counter()

    try:
        print("=" * 70)
        print("PYSPARK CSV LOADER")
        print("=" * 70)
        print(f"File       : {file_path}")
        print(f"id_run     : {id_run}")
        print(f"Collection : {collection_name}")
        print()

        schema = build_raw_schema()

        df = (
            spark.read
            .option("header", True)
            .option("encoding", "UTF-8")
            .option("multiLine", True)
            .option("quote", '"')
            .option("escape", '"')
            .schema(schema)
            .csv(str(file_path))
        )

        partitions = df.rdd.getNumPartitions()

        print(f"Partitions: {partitions}")

        record_count = df.count()

        print(f"Records read: {record_count}")

        raw_df = (
            df
            .withColumn(
                "id_run",
                F.lit(id_run),
            )
            .withColumn(
                "source_file",
                F.lit(str(file_path)),
            )
            .withColumn(
                "engine_used",
                F.lit("PYSPARK"),
            )
        )

        print()
        print("Writing to MongoDB...")

        (
            raw_df.write
            .format("mongodb")
            .mode("append")
            .option(
                "spark.mongodb.write.connection.uri",
                MONGODB_URI,
            )
            .option(
                "database",
                MONGODB_DATABASE,
            )
            .option(
                "collection",
                collection_name,
            )
            .save()
        )

        elapsed = time.perf_counter() - start_time

        throughput = (
            record_count / elapsed
            if elapsed > 0
            else 0
        )

        result = {
            "file": str(file_path),
            "id_run": id_run,
            "engine_used": "PYSPARK",
            "records_read": record_count,
            "partitions": partitions,
            "seconds_elapsed": round(
                elapsed,
                3,
            ),
            "throughput_records_per_sec": round(
                throughput,
                2,
            ),
        }

        print()
        print("-" * 70)
        print("PYSPARK LOAD COMPLETED")
        print("-" * 70)
        print(f"Records    : {record_count}")
        print(f"Partitions : {partitions}")
        print(f"Elapsed    : {elapsed:.3f}s")
        print(
            f"Throughput : "
            f"{throughput:.2f} records/sec"
        )
        print("=" * 70)

        return result

    finally:
        spark.stop()


def main() -> None:

    parser = argparse.ArgumentParser(
        description="Load CSV using PySpark."
    )

    parser.add_argument(
        "--input",
        required=True,
    )

    parser.add_argument(
        "--collection",
        default=MONGODB_RAW_COLLECTION,
    )

    args = parser.parse_args()

    id_run = (
        "spark_test_"
        + time.strftime(
            "%Y%m%dT%H%M%SZ",
            time.gmtime(),
        )
    )

    result = load_large_csv_to_raw(
        file_path=Path(args.input),
        id_run=id_run,
        collection_name=args.collection,
    )

    print()
    print("Result:")
    print(result)


if __name__ == "__main__":
    main()