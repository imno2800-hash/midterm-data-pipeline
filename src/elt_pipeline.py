from __future__ import annotations

from typing import Any, Mapping

from config.settings import MONGODB_VALIDATED_COLLECTION

from src.incremental_loader import (
    INSERT,
    UPDATE,
    UNCHANGED,
    classify_delta,
    filter_by_watermark,
    get_watermark as calculate_watermark,
)

from src.metrics import (
    PipelineMetrics,
    create_metrics,
    save_results,
)

from src.mongo_setup import (
    get_database,
    get_mongo_client,
    get_watermark as load_watermark,
    save_pipeline_metadata,
    save_watermark,
)


def load_existing_records(
    database,
    records: list[Mapping[str, Any]],
) -> dict[str, dict[str, Any]]:
    """
    Load the current validated state for the order_ids
    contained in the incoming Delta.
    """

    collection = database[
        MONGODB_VALIDATED_COLLECTION
    ]

    order_ids = [
        record["order_id"]
        for record in records
        if record.get("order_id")
    ]

    if not order_ids:
        return {}

    existing_records: dict[str, dict[str, Any]] = {}

    cursor = collection.find(
        {
            "order_id": {
                "$in": order_ids
            }
        }
    )

    for document in cursor:
        order_id = document.get("order_id")

        if order_id:
            existing_records[order_id] = document

    return existing_records


def process_delta(
    database,
    delta_records: list[Mapping[str, Any]],
    metrics: PipelineMetrics,
) -> list[dict[str, Any]]:
    """
    Classify and apply Delta records.

    Student 2:
        Classification logic.

    Omar:
        MongoDB write + metrics.
    """

    if not delta_records:
        return []

    collection = database[
        MONGODB_VALIDATED_COLLECTION
    ]

    existing_records = load_existing_records(
        database,
        delta_records,
    )

    classifications = classify_delta(
        delta_records,
        existing_records,
    )

    results = []

    for item in classifications:

        record = item["record"]
        classification = item["classification"]

        try:
            if classification == INSERT:

                collection.insert_one(record)

                metrics.record_insert()

            elif classification == UPDATE:

                collection.update_one(
                    {
                        "order_id": record["order_id"]
                    },
                    {
                        "$set": record
                    },
                    upsert=False,
                )

                metrics.record_update()

            elif classification == UNCHANGED:

                metrics.record_unchanged()

            else:
                raise ValueError(
                    f"Unknown classification: "
                    f"{classification}"
                )

            results.append(
                {
                    "order_id": record["order_id"],
                    "classification": classification,
                }
            )

        except Exception:

            metrics.record_failure()
            raise

    return results


def run_elt_pipeline(
    delta_records: list[Mapping[str, Any]],
    run_id: str,
    database=None,
) -> dict[str, Any]:
    """
    Execute one incremental ELT run.

    Flow:

        Previous Watermark
                ↓
        Filter Delta Records
                ↓
        Classification
                ↓
        MongoDB
                ↓
        Metrics
                ↓
        New Watermark
                ↓
        Metadata
    """

    if not run_id:
        raise ValueError(
            "run_id must not be empty."
        )

    metrics = create_metrics(
        run_id=run_id,
        used_engine="INCREMENTAL",
    )

    client = None

    try:

        # --------------------------------------------------
        # MongoDB connection
        # --------------------------------------------------

        if database is None:

            client = get_mongo_client()

            client.admin.command("ping")

            database = get_database(client)

        # --------------------------------------------------
        # Previous Watermark
        # --------------------------------------------------

        previous_watermark = load_watermark(
            database
        )

        # --------------------------------------------------
        # Filter Delta
        # --------------------------------------------------

        filtered_records = filter_by_watermark(
            list(delta_records),
            previous_watermark,
        )

        # --------------------------------------------------
        # Process Delta
        # --------------------------------------------------

        process_delta(
            database,
            filtered_records,
            metrics,
        )

        # --------------------------------------------------
        # Calculate New Watermark
        # --------------------------------------------------

        new_watermark = calculate_watermark(
            filtered_records
        )

        if new_watermark is not None:

            metrics.set_watermark(
                new_watermark
            )

            save_watermark(
                database,
                new_watermark,
            )

        elif previous_watermark is not None:

            metrics.set_watermark(
                previous_watermark
            )

        # --------------------------------------------------
        # Finish
        # --------------------------------------------------

        metrics.finish(
            status="SUCCESS"
        )
        save_results(metrics)

        # --------------------------------------------------
        # Save Metadata
        # --------------------------------------------------

        save_pipeline_metadata(
            database,
            metrics.to_dict(),
        )

        return metrics.to_dict()

    except Exception:

        metrics.finish(
            status="FAILED"
        )

        try:
         save_results(metrics)
        except Exception:
            pass

        if database is not None:

            try:
                save_pipeline_metadata(
                    database,
                    metrics.to_dict(),
                )
            except Exception:
                pass

        raise
        
    finally:

        if client is not None:
            client.close()