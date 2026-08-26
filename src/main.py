from __future__ import annotations

import argparse
import csv
import time
from pathlib import Path
from typing import Any

from config.settings import (
    BATCH_SIZE,
    INPUT_FILE_PATH,
)

from src.batch_loader import load_csv_batch
from src.file_router import print_route, route_file
from src.metrics import create_metrics, save_results
from src.mongo_setup import (
    apply_record,
    get_database,
    get_mongo_client,
    get_collections,
    save_pipeline_metadata,
)
from src.quality_rules import validate_records
from src.spark_loader import load_large_csv_to_raw


# ============================================================
# Read CSV in batches
# ============================================================

def read_csv_batches(
    file_path: Path,
    batch_size: int = BATCH_SIZE,
):
    """
    Stream CSV records in batches.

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

    with file_path.open(
        mode="r",
        encoding="utf-8-sig",
        newline="",
    ) as source:

        reader = csv.DictReader(source)

        if reader.fieldnames is None:
            raise ValueError(
                "CSV file does not contain a header."
            )

        batch: list[dict[str, Any]] = []

        for row in reader:
            batch.append(dict(row))

            if len(batch) >= batch_size:
                yield batch
                batch = []

        if batch:
            yield batch


# ============================================================
# Prepare validated record
# ============================================================

def prepare_validated_record(
    record: dict[str, Any],
) -> dict[str, Any]:
    """
    Prepare a quality-passed record for MongoDB validated.

    Initial/full-load records receive version=1.

    updated_at is taken from order_date because the source
    CSV does not provide Path-B version metadata.
    """

    prepared = dict(record)

    order_id = prepared.get("order_id")

    if not order_id:
        raise ValueError(
            "Validated record must contain order_id."
        )

    if "version" not in prepared:
        prepared["version"] = 1

    if not prepared.get("updated_at"):

        order_date = prepared.get("order_date")

        if order_date:
            prepared["updated_at"] = str(
                order_date
            )
        else:
            prepared["updated_at"] = (
                time.strftime(
                    "%Y-%m-%dT%H:%M:%S",
                    time.gmtime(),
                )
            )

    return prepared


# ============================================================
# Save quarantine batch
# ============================================================

def save_quarantine_batch(
    collection,
    records: list[dict[str, Any]],
    id_run: str,
) -> int:
    """
    Save failed quality records into orders_quarantine.
    """

    if not records:
        return 0

    ingested_at = time.strftime(
        "%Y-%m-%dT%H:%M:%SZ",
        time.gmtime(),
    )

    documents = []

    for result in records:

        documents.append(
            {
                "id_run": id_run,
                "ingested_at": ingested_at,
                "quality_status": result[
                    "quality_status"
                ],
                "quality_errors": result[
                    "quality_errors"
                ],
                "record_raw": result[
                    "record_raw"
                ],
            }
        )

    collection.insert_many(
        documents,
        ordered=False,
    )

    return len(documents)


# ============================================================
# Process one quality batch
# ============================================================

def process_quality_batch(
    records: list[dict[str, Any]],
    id_run: str,
    validated_collection,
    quarantine_collection,
    metrics,
) -> dict[str, int]:
    """
    Validate one batch and persist the results.

    PASS:
        normalized record -> orders_validated

    FAIL:
        original record + quality errors -> orders_quarantine
    """

    results = validate_records(
        records
    )

    batch_valid = 0
    batch_quarantine = 0
    batch_inserted = 0
    batch_updated = 0
    batch_unchanged = 0

    quarantine_records = []

    for original, result in zip(
        records,
        results,
    ):

        if result["quality_status"] == "PASS":

            normalized = result[
                "normalized_record"
            ]

            prepared = prepare_validated_record(
                normalized
            )

            try:

                classification = apply_record(
                    validated_collection,
                    prepared,
                )

                if classification == "INSERT":
                    metrics.record_insert()
                    batch_inserted += 1

                elif classification == "UPDATE":
                    metrics.record_update()
                    batch_updated += 1

                elif classification == "UNCHANGED":
                    metrics.record_unchanged()
                    batch_unchanged += 1

                else:
                    raise ValueError(
                        f"Unknown classification: "
                        f"{classification}"
                    )

                batch_valid += 1

            except Exception:
                metrics.record_failure()
                raise

        else:

            quarantine_records.append(
                {
                    "quality_status": result[
                        "quality_status"
                    ],
                    "quality_errors": result[
                        "quality_errors"
                    ],
                    "record_raw": dict(original),
                }
            )

            batch_quarantine += 1

    if quarantine_records:

        save_quarantine_batch(
            quarantine_collection,
            quarantine_records,
            id_run,
        )

    metrics.count_valid += batch_valid
    metrics.count_quarantine += batch_quarantine

    return {
        "valid": batch_valid,
        "quarantine": batch_quarantine,
        "inserted": batch_inserted,
        "updated": batch_updated,
        "unchanged": batch_unchanged,
    }


# ============================================================
# Run pipeline
# ============================================================

def run_pipeline(
    input_file: Path,
) -> dict[str, Any]:
    """
    Execute the main full-load pipeline.

    Flow:

        CSV
         ↓
        File Router
         ↓
        Python Batch / PySpark
         ↓
        orders_raw
         ↓
        Quality Rules
         ↓
        ┌───────────────┐
        │               │
        PASS            FAIL
         ↓               ↓
    validated       quarantine
         ↓
       Metrics
         ↓
      Metadata
    """

    # --------------------------------------------------------
    # File Router
    # --------------------------------------------------------

    route = route_file(
        input_file
    )

    print_route(
        route
    )

    # --------------------------------------------------------
    # Metrics
    # --------------------------------------------------------

    metrics = create_metrics(
        run_id=route.id_run,
        file_name=str(
            route.file_path
        ),
        file_size_mb=route.file_size_mb,
        used_engine=route.engine,
        batch_size=(
            BATCH_SIZE
            if route.engine == "PYTHON_BATCH"
            else None
        ),
    )

    client = None

    try:

        # ----------------------------------------------------
        # MongoDB
        # ----------------------------------------------------

        client = get_mongo_client()

        client.admin.command(
            "ping"
        )

        database = get_database(
            client
        )

        collections = get_collections(
            database
        )

        # ----------------------------------------------------
        # Raw Load
        # ----------------------------------------------------

        print()
        print("=" * 70)
        print("RAW INGESTION")
        print("=" * 70)

        if route.engine == "PYTHON_BATCH":

            load_result = load_csv_batch(
                file_path=route.file_path,
                id_run=route.id_run,
                engine_used=route.engine,
                batch_size=BATCH_SIZE,
            )

            metrics.read_rows = load_result[
                "records_loaded"
            ]

            metrics.loaded_raw = load_result[
                "records_loaded"
            ]

            metrics.batch_size = load_result[
                "batch_size"
            ]

        elif route.engine == "PYSPARK":

            load_result = load_large_csv_to_raw(
                file_path=route.file_path,
                id_run=route.id_run,
            )

            metrics.read_rows = load_result[
                "records_read"
            ]

            metrics.loaded_raw = load_result[
                "records_read"
            ]

            metrics.partitions = load_result[
                "partitions"
            ]

        else:

            raise ValueError(
                f"Unsupported engine: "
                f"{route.engine}"
            )

        # ----------------------------------------------------
        # Quality + Validated + Quarantine
        # ----------------------------------------------------

        print()
        print("=" * 70)
        print("QUALITY + VALIDATED + QUARANTINE")
        print("=" * 70)

        total_read = 0
        total_valid = 0
        total_quarantine = 0

        batch_number = 0

        for records in read_csv_batches(
            route.file_path,
            BATCH_SIZE,
        ):

            batch_number += 1

            total_read += len(records)

            result = process_quality_batch(
                records=records,
                id_run=route.id_run,
                validated_collection=collections[
                    "validated"
                ],
                quarantine_collection=collections[
                    "quarantine"
                ],
                metrics=metrics,
            )

            total_valid += result[
                "valid"
            ]

            total_quarantine += result[
                "quarantine"
            ]

            print(
                f"Quality batch #{batch_number:>4} | "
                f"Records: {len(records):>5} | "
                f"Valid: {result['valid']:>5} | "
                f"Quarantine: "
                f"{result['quarantine']:>5} | "
                f"Inserted: "
                f"{result['inserted']:>5} | "
                f"Updated: "
                f"{result['updated']:>5} | "
                f"Unchanged: "
                f"{result['unchanged']:>5}"
            )

        # ----------------------------------------------------
        # Validate counts
        # ----------------------------------------------------

        if (
            metrics.loaded_raw
            != total_read
        ):
            print()
            print(
                "WARNING: raw load count and "
                "quality input count differ."
            )

            print(
                f"Raw loaded : "
                f"{metrics.loaded_raw}"
            )

            print(
                f"Quality read: "
                f"{total_read}"
            )

        # ----------------------------------------------------
        # Finish Metrics
        # ----------------------------------------------------

        metrics.finish(
            status="SUCCESS"
        )

        result = metrics.to_dict()

        # ----------------------------------------------------
        # Save results.json
        # ----------------------------------------------------

        save_results(
            metrics
        )

        # ----------------------------------------------------
        # Save MongoDB metadata
        # ----------------------------------------------------

        save_pipeline_metadata(
            database,
            result,
        )

        # ----------------------------------------------------
        # Final Summary
        # ----------------------------------------------------

        print()
        print("=" * 70)
        print("MAIN PIPELINE COMPLETED")
        print("=" * 70)

        print(
            f"Run ID           : "
            f"{route.id_run}"
        )

        print(
            f"Engine           : "
            f"{route.engine}"
        )

        print(
            f"Raw records      : "
            f"{metrics.loaded_raw}"
        )

        print(
            f"Quality records  : "
            f"{total_read}"
        )

        print(
            f"Valid records    : "
            f"{metrics.count_valid}"
        )

        print(
            f"Quarantine       : "
            f"{metrics.count_quarantine}"
        )

        print(
            f"Inserted         : "
            f"{metrics.count_inserted}"
        )

        print(
            f"Updated          : "
            f"{metrics.count_updated}"
        )

        print(
            f"Unchanged        : "
            f"{metrics.count_unchanged}"
        )

        print(
            f"Failed           : "
            f"{metrics.count_failed}"
        )

        print(
            f"Elapsed          : "
            f"{metrics.seconds_elapsed:.3f}s"
        )

        print("=" * 70)

        return result

    except Exception:

        metrics.finish(
            status="FAILED"
        )

        try:
            save_results(
                metrics
            )
        except Exception:
            pass

        raise

    finally:

        if client is not None:
            client.close()


# ============================================================
# CLI
# ============================================================

def main() -> None:

    parser = argparse.ArgumentParser(
        description=(
            "Run the main hybrid data pipeline."
        )
    )

    parser.add_argument(
        "--input",
        type=Path,
        default=INPUT_FILE_PATH,
        help=(
            "Input CSV file. "
            "Defaults to INPUT_FILE."
        ),
    )

    args = parser.parse_args()

    run_pipeline(
        args.input.resolve()
    )


if __name__ == "__main__":
    main()