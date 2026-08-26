from __future__ import annotations

from pymongo import MongoClient
from pymongo.collection import Collection
from pymongo.database import Database

from config.settings import (
    MONGODB_DATABASE,
    MONGODB_QUARANTINE_COLLECTION,
    MONGODB_RAW_COLLECTION,
    MONGODB_URI,
    MONGODB_VALIDATED_COLLECTION,
)


def get_mongo_client() -> MongoClient:
    """
    Create and return a MongoDB client.
    """
    return MongoClient(
        MONGODB_URI,
        serverSelectionTimeoutMS=5000,
    )


def get_database(
    client: MongoClient,
) -> Database:
    """
    Return the configured MongoDB database.
    """
    return client[MONGODB_DATABASE]


def get_collections(
    database: Database,
) -> dict[str, Collection]:
    """
    Return the main project collections.
    """
    return {
        "raw": database[MONGODB_RAW_COLLECTION],
        "validated": database[MONGODB_VALIDATED_COLLECTION],
        "quarantine": database[MONGODB_QUARANTINE_COLLECTION],
        "metadata": database["pipeline_metadata"],
    }


def create_indexes(
    collections: dict[str, Collection],
) -> None:
    """
    Create MongoDB indexes required by the pipeline.

    order_id is unique in the validated collection because
    the validated layer represents the current state of each order.
    """

    collections["validated"].create_index(
        [("order_id", 1)],
        unique=True,
        name="unique_order_id",
    )

    collections["raw"].create_index(
        [("id_run", 1)],
        name="idx_id_run",
    )

    collections["raw"].create_index(
        [("record_raw.order_id", 1)],
        name="idx_raw_order_id",
    )

    collections["metadata"].create_index(
        [("run_id", 1)],
        unique=True,
        name="unique_run_id",
    )

    collections["metadata"].create_index(
        [("created_at", -1)],
        name="idx_metadata_created_at",
    )


def setup_mongodb() -> dict[str, object]:
    """
    Connect to MongoDB, initialize the database,
    get the required collections, and create indexes.

    Returns a dictionary containing the client,
    database, and collections.
    """
    client = get_mongo_client()

    try:
        # Force a connection test.
        client.admin.command("ping")

        database = get_database(client)
        collections = get_collections(database)

        create_indexes(collections)

        

        return {
            "client": client,
            "database": database,
            "collections": collections,
        }

    except Exception:
        client.close()
        raise

def get_existing_record(
    collection: Collection,
    order_id: str,
) -> dict | None:
    """
    Retrieve the current validated record by order_id.
    """
    if not order_id:
        raise ValueError("order_id must not be empty.")

    return collection.find_one(
        {"order_id": order_id}
    )


def upsert_record(
    collection: Collection,
    record: dict,
):
    """
    Insert a new record or update an existing record
    using order_id as the logical key.

    The actual decision whether the record is INSERT,
    UPDATE, or UNCHANGED should be made by incremental_loader.py.
    """

    order_id = record.get("order_id")

    if not order_id:
        raise ValueError(
            "Record must contain order_id."
        )

    result = collection.update_one(
        {"order_id": order_id},
        {"$set": record},
        upsert=True,
    )

    return result

from src.incremental_loader import (
    INSERT,
    UPDATE,
    UNCHANGED,
    classify_record,
)

def apply_record(
    collection: Collection,
    record: dict,
) -> str:
    """
    Apply one incremental record to MongoDB.

    The record is classified against the current MongoDB
    document before any write is performed.

    Returns:
        INSERT
        UPDATE
        UNCHANGED
    """

    order_id = record.get("order_id")

    if not order_id:
        raise ValueError(
            "Record must contain order_id."
        )

    existing_record = get_existing_record(
        collection,
        order_id,
    )

    classification = classify_record(
        record,
        existing_record,
    )

    if classification == INSERT:
        collection.insert_one(record)

    elif classification == UPDATE:
        collection.update_one(
            {"order_id": order_id},
            {"$set": record},
            upsert=False,
        )

    elif classification == UNCHANGED:
        pass

    else:
        raise ValueError(
            f"Unknown classification: {classification}"
        )

    return classification

from datetime import datetime, timezone
from typing import Any


METADATA_COLLECTION = "pipeline_metadata"


def save_pipeline_metadata(
    database: Database,
    metrics: dict[str, Any],
) -> None:
    """
    Save one completed pipeline run to MongoDB metadata.
    """

    if not metrics.get("run_id"):
        raise ValueError(
            "metrics must contain run_id."
        )

    metadata_collection = database[
        METADATA_COLLECTION
    ]

    document = {
        **metrics,
        "created_at": (
            datetime.now(timezone.utc).isoformat()
        ),
    }

    metadata_collection.insert_one(
        document
    )


def get_latest_successful_metadata(
    database: Database,
) -> dict[str, Any] | None:
    """
    Return the latest successful pipeline run.
    """

    metadata_collection = database[
        METADATA_COLLECTION
    ]

    return metadata_collection.find_one(
        {"status": "SUCCESS"},
        sort=[
            ("created_at", -1)
        ],
    )


def save_watermark(
    database: Database,
    watermark: tuple[int, datetime] | None,
) -> None:
    """
    Persist the latest pipeline watermark.
    """

    if watermark is None:
        return

    version, updated_at = watermark

    metadata_collection = database[
        METADATA_COLLECTION
    ]

    metadata_collection.update_one(
        {
            "_metadata_type": "watermark"
        },
        {
            "$set": {
                "_metadata_type": "watermark",
                "version": version,
                "updated_at": updated_at.isoformat(),
                "saved_at": (
                    datetime.now(
                        timezone.utc
                    ).isoformat()
                ),
            }
        },
        upsert=True,
    )


def get_watermark(
    database: Database,
) -> tuple[int, datetime] | None:
    """
    Retrieve the latest persisted watermark.
    """

    metadata_collection = database[
        METADATA_COLLECTION
    ]

    document = metadata_collection.find_one(
        {
            "_metadata_type": "watermark"
        }
    )

    if document is None:
        return None

    version = document.get("version")
    updated_at = document.get("updated_at")

    if version is None or updated_at is None:
        return None

    return (
        int(version),
        datetime.fromisoformat(
            updated_at
        ),
    )

def check_mongodb_connection() -> bool:
    """
    Check whether MongoDB is reachable.
    """
    client = get_mongo_client()

    try:
        client.admin.command("ping")
        return True
    except Exception:
        return False
    finally:
        client.close()


if __name__ == "__main__":
    client = get_mongo_client()

    try:
        client.admin.command("ping")

        database = get_database(client)
        collections = get_collections(database)

        create_indexes(collections)

        print("=" * 60)
        print("MongoDB SETUP")
        print("=" * 60)
        print(f"Database: {MONGODB_DATABASE}")
        print()
        print("Collections:")

        for name, collection in collections.items():
            print(f"  {name:<12} -> {collection.name}")

        print()
        print("MongoDB connection: OK")
        print("Indexes: OK")
        print("=" * 60)

    finally:
        client.close()