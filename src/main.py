from __future__ import annotations

from pymongo import UpdateOne

import argparse
import csv
import time
from pathlib import Path
from typing import Any, Iterable

from config.settings import (
    BATCH_SIZE,
    INPUT_FILE_PATH,
    MONGODB_RAW_COLLECTION,
)

from src.batch_loader import load_csv_batch
from src.file_router import route_file, print_route
from src.metrics import (
    create_metrics,
    save_results,
)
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
# CONSTANTS
# ============================================================

RAW_METADATA_FIELDS = {
    "_id",
    "id_run",
    "source_file",
    "source_row_number",
    "engine_used",
    "ingested_at",
    "record_raw",
}


# ============================================================
# CSV READER
# ============================================================

def read_csv_batches(
    file_path: Path,
    batch_size: int = BATCH_SIZE,
) -> Iterable[list[dict[str, Any]]]:
    """
    Stream CSV records in batches.

    The complete CSV is never loaded into memory.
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

            batch.append(
                dict(row)
            )

            if len(batch) >= batch_size:

                yield batch
                batch = []

        if batch:
            yield batch


# ============================================================
# RAW DOCUMENT NORMALIZATION
# ============================================================

def extract_raw_record(
    document: dict[str, Any],
) -> dict[str, Any]:
    """
    Extract the actual order record from one MongoDB Raw
    document.

    Supported formats:

    Python Batch Loader:
        {
            "record_raw": {...},
            "id_run": "...",
            ...
        }

    PySpark Loader:
        {
            "order_id": "...",
            "order_date": "...",
            ...
            "id_run": "...",
        }

    IMPORTANT:
    Missing order_id is NOT an exception.
    The record is passed to quality validation so it can
    be quarantined correctly.
    """

    # --------------------------------------------------------
    # Format 1: Python batch
    # --------------------------------------------------------

    record_raw = document.get(
        "record_raw"
    )

    if isinstance(
        record_raw,
        dict,
    ):

        # Return a copy.
        return dict(
            record_raw
        )

    # --------------------------------------------------------
    # Format 2: PySpark / direct Raw document
    # --------------------------------------------------------

    record = {
        key: value
        for key, value in document.items()
        if key not in RAW_METADATA_FIELDS
    }

    return record


# ============================================================
# MONGODB RAW READER
# ============================================================

def read_raw_batches(
    raw_collection,
    batch_size: int = BATCH_SIZE,
    limit: int | None = None,
) -> Iterable[list[dict[str, Any]]]:
    """
    Stream MongoDB Raw records in batches.

    IMPORTANT:

    - orders_raw is READ ONLY.
    - No record is rejected here because of missing fields.
    - Quality rules are responsible for deciding PASS/FAIL.

    The Python application controls processing batches.
    We intentionally do NOT configure PyMongo cursor batch_size
    because it causes severe latency with the current MongoDB
    Raw dataset/environment.
    """

    if batch_size <= 0:
        raise ValueError(
            "batch_size must be greater than zero."
        )

    if limit is not None and limit <= 0:
        raise ValueError(
            "limit must be greater than zero."
        )

    # --------------------------------------------------------
    # Read the MongoDB cursor using the driver's default
    # cursor batching.
    #
    # IMPORTANT:
    # Do NOT use:
    #
    #     .batch_size(batch_size)
    #
    # The Python processing layer below still groups records
    # into batches of batch_size.
    # --------------------------------------------------------

    cursor = raw_collection.find(
        {},
        {
            "_id": 0,
        },
    )

    batch: list[dict[str, Any]] = []
    count = 0

    try:

        for document in cursor:

            original_document = dict(
                document
            )

            record = extract_raw_record(
                original_document
            )

            # ------------------------------------------------
            # Do NOT reject records here.
            #
            # Missing fields are quality issues and must be
            # handled by quality_rules.py.
            # ------------------------------------------------

            if not record:

                record = {
                    key: value
                    for key, value
                    in original_document.items()
                    if key != "_id"
                }

            batch.append(
                record
            )

            count += 1

            # ------------------------------------------------
            # Python processing batch
            # ------------------------------------------------

            if len(batch) >= batch_size:

                yield batch
                batch = []

            # ------------------------------------------------
            # Limit
            # ------------------------------------------------

            if (
                limit is not None
                and count >= limit
            ):
                break

        # ----------------------------------------------------
        # Remaining records
        # ----------------------------------------------------

        if batch:
            yield batch

    finally:

        cursor.close()

# ============================================================
# VALIDATED RECORD PREPARATION
# ============================================================

def prepare_validated_record(
    record: dict[str, Any],
) -> dict[str, Any]:
    """
    Prepare a quality-passed record for Validated.

    Initial-load records receive:

        version = 1

    updated_at is derived from order_date when the
    source does not provide Path-B metadata.
    """

    prepared = dict(
        record
    )

    order_id = prepared.get(
        "order_id"
    )

    if not order_id:
        raise ValueError(
            "Cannot prepare validated record "
            "without order_id."
        )

    # --------------------------------------------------------
    # Initial-load metadata
    # --------------------------------------------------------

    if "version" not in prepared:

        prepared["version"] = 1

    if not prepared.get(
        "updated_at"
    ):

        order_date = prepared.get(
            "order_date"
        )

        if order_date:

            prepared["updated_at"] = str(
                order_date
            )

        else:

            prepared["updated_at"] = time.strftime(
                "%Y-%m-%dT%H:%M:%S",
                time.gmtime(),
            )

    return prepared


# ============================================================
# QUARANTINE
# ============================================================

def save_quarantine_batch(
    collection,
    records: list[dict[str, Any]],
    id_run: str,
) -> int:
    """
    Save failed quality records to orders_quarantine.

    The original input record is preserved in record_raw.
    """

    if not records:
        return 0

    ingested_at = time.strftime(
        "%Y-%m-%dT%H:%M:%SZ",
        time.gmtime(),
    )

    documents: list[dict[str, Any]] = []

    for item in records:

        original = item.get(
            "record_raw"
        )

        if not isinstance(
            original,
            dict,
        ):
            original = {}

        # ----------------------------------------------------
        # Never intentionally store an empty record_raw.
        #
        # If it somehow happens, preserve the quality result
        # itself rather than crashing the entire pipeline.
        # ----------------------------------------------------

        if not original:

            original = {
                "_quality_source_empty": True,
            }

        documents.append(
            {
                "id_run": id_run,
                "ingested_at": ingested_at,
                "quality_status": item.get(
                    "quality_status",
                    "FAIL",
                ),
                "quality_errors": item.get(
                    "quality_errors",
                    [],
                ),
                "record_raw": original,
            }
        )

    if documents:

        collection.insert_many(
            documents,
            ordered=False,
        )

    return len(documents)

def bulk_apply_validated_records(
    collection,
    records: list[dict[str, Any]],
    metrics,
) -> dict[str, int]:
    """
    Apply validated records using MongoDB bulk operations.

    The current state is loaded once for all order_ids,
    then INSERT / UPDATE / UNCHANGED decisions are made
    locally.

    This avoids one MongoDB round-trip per record.
    """

    if not records:
        return {
            "inserted": 0,
            "updated": 0,
            "unchanged": 0,
        }

    # --------------------------------------------------------
    # Collect valid order IDs
    # --------------------------------------------------------

    order_ids = [
        record["order_id"]
        for record in records
        if record.get("order_id")
    ]

    if not order_ids:
        return {
            "inserted": 0,
            "updated": 0,
            "unchanged": 0,
        }

    # Remove duplicates while preserving order.
    order_ids = list(
        dict.fromkeys(order_ids)
    )

    # --------------------------------------------------------
    # ONE read from MongoDB
    # --------------------------------------------------------

    existing_records = {}

    cursor = collection.find(
        {
            "order_id": {
                "$in": order_ids
            }
        }
    )

    try:

        for document in cursor:

            order_id = document.get(
                "order_id"
            )

            if order_id:
                existing_records[
                    order_id
                ] = document

    finally:

        cursor.close()

    # --------------------------------------------------------
    # Classify locally
    # --------------------------------------------------------

    insert_records = []
    update_operations = []

    inserted_count = 0
    updated_count = 0
    unchanged_count = 0

    for record in records:

        order_id = record.get(
            "order_id"
        )

        if not order_id:
            continue

        existing = existing_records.get(
            order_id
        )

        # ----------------------------------------------------
        # INSERT
        # ----------------------------------------------------

        if existing is None:

            insert_records.append(
                record
            )

            inserted_count += 1

            continue

        # ----------------------------------------------------
        # Compare version / updated_at
        # ----------------------------------------------------

        incoming_version = record.get(
            "version"
        )

        existing_version = existing.get(
            "version"
        )

        incoming_updated_at = str(
            record.get(
                "updated_at",
                ""
            )
        )

        existing_updated_at = str(
            existing.get(
                "updated_at",
                ""
            )
        )

        # ----------------------------------------------------
        # Newer record
        # ----------------------------------------------------

        is_newer = False

        if (
            incoming_version is not None
            and existing_version is not None
        ):

            try:

                is_newer = (
                    int(incoming_version)
                    > int(existing_version)
                )

            except (
                TypeError,
                ValueError,
            ):

                is_newer = (
                    incoming_updated_at
                    > existing_updated_at
                )

        elif incoming_updated_at:

            is_newer = (
                incoming_updated_at
                > existing_updated_at
            )

        # ----------------------------------------------------
        # UPDATE
        # ----------------------------------------------------

        if is_newer:

            update_operations.append(
                UpdateOne(
                    {
                        "order_id": order_id
                    },
                    {
                        "$set": record
                    },
                    upsert=False,
                )
            )

            updated_count += 1

        # ----------------------------------------------------
        # UNCHANGED
        # ----------------------------------------------------

        else:

            unchanged_count += 1

    # --------------------------------------------------------
    # INSERT in bulk
    # --------------------------------------------------------

    if insert_records:

        collection.insert_many(
            insert_records,
            ordered=False,
        )

    # --------------------------------------------------------
    # UPDATE in bulk
    # --------------------------------------------------------

    if update_operations:

        collection.bulk_write(
            update_operations,
            ordered=False,
        )

    # --------------------------------------------------------
    # Metrics
    # --------------------------------------------------------

    for _ in range(inserted_count):
        metrics.record_insert()

    for _ in range(updated_count):
        metrics.record_update()

    for _ in range(unchanged_count):
        metrics.record_unchanged()

    return {
        "inserted": inserted_count,
        "updated": updated_count,
        "unchanged": unchanged_count,
    }

# ============================================================
# QUALITY BATCH
# ============================================================

def process_quality_batch(
    records: list[dict[str, Any]],
    id_run: str,
    validated_collection,
    quarantine_collection,
    metrics,
) -> dict[str, int]:
    """
    Validate one batch and write the results.

    PASS:
        -> orders_validated

    FAIL:
        -> orders_quarantine

    Validated writes use bulk MongoDB operations.
    """

    if not records:

        return {
            "valid": 0,
            "quarantine": 0,
            "inserted": 0,
            "updated": 0,
            "unchanged": 0,
        }

    # --------------------------------------------------------
    # Quality validation
    # --------------------------------------------------------

    results = validate_records(
        records
    )

    if len(results) != len(records):

        raise RuntimeError(
            "Quality validator returned "
            "an unexpected number of results."
        )

    valid_records = []
    quarantine_records = []

    # --------------------------------------------------------
    # Separate PASS / FAIL
    # --------------------------------------------------------

    for original, result in zip(
        records,
        results,
    ):

        quality_status = result.get(
            "quality_status"
        )

        quality_errors = result.get(
            "quality_errors",
            [],
        )

        if quality_status == "PASS":

            normalized = result.get(
                "normalized_record"
            )

            if not isinstance(
                normalized,
                dict,
            ):

                raise RuntimeError(
                    "PASS result does not contain "
                    "normalized_record."
                )

            prepared = prepare_validated_record(
                normalized
            )

            valid_records.append(
                prepared
            )

        else:

            quarantine_records.append(
                {
                    "quality_status": (
                        quality_status
                        or "FAIL"
                    ),
                    "quality_errors": (
                        quality_errors
                    ),
                    "record_raw": dict(
                        original
                    ),
                }
            )

    # --------------------------------------------------------
    # Bulk Validated
    # --------------------------------------------------------

    bulk_result = (
        bulk_apply_validated_records(
            collection=validated_collection,
            records=valid_records,
            metrics=metrics,
        )
    )

    # --------------------------------------------------------
    # Quarantine
    # --------------------------------------------------------

    if quarantine_records:

        save_quarantine_batch(
            collection=quarantine_collection,
            records=quarantine_records,
            id_run=id_run,
        )

    # --------------------------------------------------------
    # Metrics
    # --------------------------------------------------------

    valid_count = len(
        valid_records
    )

    quarantine_count = len(
        quarantine_records
    )

    metrics.count_valid += (
        valid_count
    )

    metrics.count_quarantine += (
        quarantine_count
    )

    return {
        "valid": valid_count,
        "quarantine": quarantine_count,
        "inserted": bulk_result[
            "inserted"
        ],
        "updated": bulk_result[
            "updated"
        ],
        "unchanged": bulk_result[
            "unchanged"
        ],
    }


# ============================================================
# QUALITY SOURCE PROCESSOR
# ============================================================

def process_quality_source(
    batches: Iterable[list[dict[str, Any]]],
    id_run: str,
    collections,
    metrics,
    total_expected: int | None = None,
) -> dict[str, int]:
    """
    Process any batch source through the quality layer.

    Source can be:

        CSV
    or:
        MongoDB Raw
    """

    print()
    print("=" * 70)
    print("QUALITY + VALIDATED + QUARANTINE")
    print("=" * 70)

    total_read = 0
    total_valid = 0
    total_quarantine = 0

    batch_number = 0

    for records in batches:

        if not records:
            continue

        batch_number += 1

        total_read += len(
            records
        )

        result = process_quality_batch(
            records=records,
            id_run=id_run,
            validated_collection=(
                collections["validated"]
            ),
            quarantine_collection=(
                collections["quarantine"]
            ),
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

    # --------------------------------------------------------
    # Count verification
    # --------------------------------------------------------

    if (
        total_expected is not None
        and total_read != total_expected
    ):

        print()
        print(
            "WARNING: expected and processed "
            "record counts differ."
        )

        print(
            f"Expected : {total_expected}"
        )

        print(
            f"Processed: {total_read}"
        )

    return {
        "read": total_read,
        "valid": total_valid,
        "quarantine": total_quarantine,
    }


# ============================================================
# NORMAL CSV PIPELINE
# ============================================================

def run_pipeline(
    input_file: Path,
) -> dict[str, Any]:
    """
    Execute:

        CSV
         ↓
        Router
         ↓
        Raw
         ↓
        Quality
         ↓
        Validated / Quarantine
         ↓
        Metrics
         ↓
        Metadata
    """

    route = route_file(
        input_file
    )

    print_route(
        route
    )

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
        # Raw ingestion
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
        # Quality FROM MongoDB Raw
        # ----------------------------------------------------

        quality_result = process_quality_source(
            batches=read_raw_batches(
                raw_collection=collections[
                    "raw"
                ],
                batch_size=BATCH_SIZE,
                limit=metrics.loaded_raw,
            ),
            id_run=route.id_run,
            collections=collections,
            metrics=metrics,
            total_expected=metrics.loaded_raw,
        )

        # ----------------------------------------------------
        # Finish
        # ----------------------------------------------------

        metrics.finish(
            status="SUCCESS"
        )

        result = metrics.to_dict()

        save_results(
            metrics
        )

        save_pipeline_metadata(
            database,
            result,
        )

        # ----------------------------------------------------
        # Summary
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
            f"{quality_result['read']}"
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
# PROCESS EXISTING RAW
# ============================================================

def run_from_raw(
    limit: int | None = None,
) -> dict[str, Any]:
    """
    Process existing MongoDB orders_raw.

    orders_raw is READ ONLY.

    Flow:

        orders_raw
             ↓
        Quality Rules
             ↓
        Validated / Quarantine
             ↓
        Metrics
             ↓
        Metadata
    """

    client = None

    timestamp = time.strftime(
        "%Y%m%dT%H%M%SZ",
        time.gmtime(),
    )

    run_id = (
        f"raw_quality_{timestamp}"
    )

    metrics = create_metrics(
        run_id=run_id,
        file_name="MongoDB: orders_raw",
        used_engine="RAW_MONGODB",
        batch_size=BATCH_SIZE,
    )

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

        raw_collection = database[
            MONGODB_RAW_COLLECTION
        ]

        # ----------------------------------------------------
        # Count
        # ----------------------------------------------------

        total_raw = raw_collection.count_documents(
            {}
        )

        if total_raw == 0:

            raise RuntimeError(
                "orders_raw is empty."
            )

        selected = total_raw

        if limit is not None:

            selected = min(
                limit,
                total_raw,
            )

        # ----------------------------------------------------
        # Display
        # ----------------------------------------------------

        print()
        print("=" * 70)
        print("RAW MONGODB QUALITY PIPELINE")
        print("=" * 70)

        print(
            f"Source collection : "
            f"{MONGODB_RAW_COLLECTION}"
        )

        print(
            f"Total Raw records : "
            f"{total_raw}"
        )

        print(
            f"Records selected  : "
            f"{selected}"
        )

        print(
            f"Batch size        : "
            f"{BATCH_SIZE}"
        )

        print(
            f"Run ID            : "
            f"{run_id}"
        )

        print()
        print(
            "IMPORTANT: orders_raw "
            "will NOT be modified."
        )

        # ----------------------------------------------------
        # Quality
        # ----------------------------------------------------

        quality_result = process_quality_source(
            batches=read_raw_batches(
                raw_collection=raw_collection,
                batch_size=BATCH_SIZE,
                limit=limit,
            ),
            id_run=run_id,
            collections=collections,
            metrics=metrics,
            total_expected=selected,
        )

        metrics.read_rows = quality_result[
            "read"
        ]

        metrics.loaded_raw = quality_result[
            "read"
        ]

        # ----------------------------------------------------
        # Finish
        # ----------------------------------------------------

        metrics.finish(
            status="SUCCESS"
        )

        result = metrics.to_dict()

        save_results(
            metrics
        )

        save_pipeline_metadata(
            database,
            result,
        )

        # ----------------------------------------------------
        # Summary
        # ----------------------------------------------------

        print()
        print("=" * 70)
        print("RAW QUALITY PIPELINE COMPLETED")
        print("=" * 70)

        print(
            f"Run ID           : "
            f"{run_id}"
        )

        print(
            f"Raw records read : "
            f"{quality_result['read']}"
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
            "Midterm Data Pipeline"
        )
    )

    parser.add_argument(
        "--input",
        type=Path,
        default=None,
        help=(
            "CSV input file for normal "
            "pipeline execution."
        ),
    )

    parser.add_argument(
        "--from-raw",
        action="store_true",
        help=(
            "Process existing MongoDB "
            "orders_raw without reloading it."
        ),
    )

    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help=(
            "Maximum number of Raw records "
            "to process with --from-raw."
        ),
    )

    args = parser.parse_args()

    # --------------------------------------------------------
    # CLI validation
    # --------------------------------------------------------

    if (
        args.from_raw
        and args.input is not None
    ):

        parser.error(
            "--input cannot be used "
            "with --from-raw."
        )

    if (
        args.limit is not None
        and not args.from_raw
    ):

        parser.error(
            "--limit requires --from-raw."
        )

    if (
        args.limit is not None
        and args.limit <= 0
    ):

        parser.error(
            "--limit must be greater than zero."
        )

    # --------------------------------------------------------
    # Raw mode
    # --------------------------------------------------------

    if args.from_raw:

        run_from_raw(
            limit=args.limit
        )

        return

    # --------------------------------------------------------
    # CSV mode
    # --------------------------------------------------------

    input_file = (
        args.input
        if args.input is not None
        else INPUT_FILE_PATH
    )

    run_pipeline(
        input_file.resolve()
    )


# ============================================================
# ENTRY POINT
# ============================================================

if __name__ == "__main__":
    main()