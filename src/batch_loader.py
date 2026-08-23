import csv
import time
from pathlib import Path
from typing import Any

from pymongo import MongoClient

from config.settings import (
    BATCH_SIZE,
    MONGODB_DATABASE,
    MONGODB_RAW_COLLECTION,
    MONGODB_URI,
)


def load_csv_batch(
    file_path: Path,
    id_run: str,
    engine_used: str = "PYTHON_BATCH",
    batch_size: int = BATCH_SIZE,
) -> dict[str, Any]:
    """
    Stream a CSV file and load records into MongoDB Raw
    using configurable batches and insert_many().

    The complete CSV file is never loaded into memory.
    """

    if not file_path.exists():
        raise FileNotFoundError(
            f"Input file does not exist: {file_path}"
        )

    if batch_size <= 0:
        raise ValueError(
            "batch_size must be greater than zero."
        )

    client = MongoClient(MONGODB_URI)

    try:
        database = client[MONGODB_DATABASE]
        collection = database[MONGODB_RAW_COLLECTION]

        start_time = time.perf_counter()

        total_records = 0
        batch_number = 0

        batch = []

        print("=" * 70)
        print("PYTHON BATCH LOADER")
        print("=" * 70)
        print(f"File       : {file_path}")
        print(f"Batch size : {batch_size}")
        print(f"id_run     : {id_run}")
        print(f"Collection : {MONGODB_RAW_COLLECTION}")
        print()

        with file_path.open(
            mode="r",
            encoding="utf-8-sig",
            newline=""
        ) as source:

            reader = csv.DictReader(source)

            if reader.fieldnames is None:
                raise ValueError(
                    "CSV file does not contain a header."
                )

            for source_row_number, row in enumerate(
                reader,
                start=2
            ):
                document = {
                    "id_run": id_run,
                    "source_file": str(file_path),
                    "source_row_number": source_row_number,
                    "ingested_at": time.strftime(
                        "%Y-%m-%dT%H:%M:%SZ",
                        time.gmtime()
                    ),
                    "engine_used": engine_used,
                    "record_raw": dict(row),
                }

                batch.append(document)

                if len(batch) >= batch_size:
                    batch_number += 1

                    batch_start = time.perf_counter()

                    collection.insert_many(
                        batch,
                        ordered=False
                    )

                    batch_elapsed = (
                        time.perf_counter() - batch_start
                    )

                    batch_count = len(batch)
                    total_records += batch_count

                    batch_throughput = (
                        batch_count / batch_elapsed
                        if batch_elapsed > 0
                        else 0
                    )

                    print(
                        f"Batch #{batch_number:>4} | "
                        f"Records: {batch_count:>5} | "
                        f"Time: {batch_elapsed:>8.3f}s | "
                        f"Throughput: "
                        f"{batch_throughput:>10.2f} records/sec"
                    )

                    batch.clear()

            # Load remaining records
            if batch:
                batch_number += 1

                batch_start = time.perf_counter()

                collection.insert_many(
                    batch,
                    ordered=False
                )

                batch_elapsed = (
                    time.perf_counter() - batch_start
                )

                batch_count = len(batch)
                total_records += batch_count

                batch_throughput = (
                    batch_count / batch_elapsed
                    if batch_elapsed > 0
                    else 0
                )

                print(
                    f"Batch #{batch_number:>4} | "
                    f"Records: {batch_count:>5} | "
                    f"Time: {batch_elapsed:>8.3f}s | "
                    f"Throughput: "
                    f"{batch_throughput:>10.2f} records/sec"
                )

                batch.clear()

        elapsed = time.perf_counter() - start_time

        throughput = (
            total_records / elapsed
            if elapsed > 0
            else 0
        )

        result = {
            "file": str(file_path),
            "id_run": id_run,
            "engine_used": engine_used,
            "batch_size": batch_size,
            "batches": batch_number,
            "records_loaded": total_records,
            "seconds_elapsed": round(elapsed, 3),
            "throughput_records_per_sec": round(
                throughput,
                2
            ),
        }

        print()
        print("-" * 70)
        print("BATCH LOAD COMPLETED")
        print("-" * 70)
        print(f"Records loaded : {total_records}")
        print(f"Batches        : {batch_number}")
        print(f"Elapsed        : {elapsed:.3f}s")
        print(
            f"Throughput     : "
            f"{throughput:.2f} records/sec"
        )
        print("=" * 70)

        return result

    finally:
        client.close()