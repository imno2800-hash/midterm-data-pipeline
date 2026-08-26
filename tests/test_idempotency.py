# from datetime import datetime

import pytest

from src.incremental_loader import (
    INSERT,
    UPDATE,
    UNCHANGED,
)

from src.mongo_setup import (
    apply_record,
    get_database,
    get_mongo_client,
)


def make_record(
    order_id: str,
    version: int,
    updated_at: str,
    status: str = "confirmed",
) -> dict:
    return {
        "order_id": order_id,
        "version": version,
        "updated_at": updated_at,
        "status": status,
    }


@pytest.fixture
def mongo_collection():
    """
    Create a temporary test collection and remove it
    after the test.
    """

    client = get_mongo_client()

    try:
        client.admin.command("ping")

        database = get_database(client)

        collection = database[
            "orders_validated_test"
        ]

        collection.drop()

        collection.create_index(
            [("order_id", 1)],
            unique=True,
            name="unique_order_id",
        )

        yield collection

    except Exception as exc:
        pytest.fail(
            f"MongoDB test setup failed: {exc}"
        )

    finally:
        database = get_database(client)
        database["orders_validated_test"].drop()
        client.close()


def test_first_record_is_inserted(mongo_collection):
    record = make_record(
        "طلب-100001",
        1,
        "2025-01-01T10:00:00",
    )

    result = apply_record(
        mongo_collection,
        record,
    )

    assert result == INSERT

    assert mongo_collection.count_documents({}) == 1

    saved = mongo_collection.find_one(
        {"order_id": "طلب-100001"}
    )

    assert saved is not None
    assert saved["version"] == 1


def test_same_record_is_idempotent(mongo_collection):
    record = make_record(
        "طلب-100001",
        1,
        "2025-01-01T10:00:00",
    )

    first_result = apply_record(
        mongo_collection,
        record,
    )

    second_result = apply_record(
        mongo_collection,
        record,
    )

    assert first_result == INSERT
    assert second_result == UNCHANGED

    assert mongo_collection.count_documents({}) == 1


def test_newer_record_updates_existing_record(
    mongo_collection,
):
    first_record = make_record(
        "طلب-100001",
        1,
        "2025-01-01T10:00:00",
        status="confirmed",
    )

    second_record = make_record(
        "طلب-100001",
        2,
        "2025-01-02T10:00:00",
        status="shipped",
    )

    first_result = apply_record(
        mongo_collection,
        first_record,
    )

    second_result = apply_record(
        mongo_collection,
        second_record,
    )

    assert first_result == INSERT
    assert second_result == UPDATE

    assert mongo_collection.count_documents({}) == 1

    saved = mongo_collection.find_one(
        {"order_id": "طلب-100001"}
    )

    assert saved["version"] == 2
    assert saved["status"] == "shipped"


def test_older_record_does_not_overwrite_newer_record(
    mongo_collection,
):
    newer_record = make_record(
        "طلب-100001",
        2,
        "2025-01-02T10:00:00",
        status="shipped",
    )

    older_record = make_record(
        "طلب-100001",
        1,
        "2025-01-01T10:00:00",
        status="confirmed",
    )

    first_result = apply_record(
        mongo_collection,
        newer_record,
    )

    second_result = apply_record(
        mongo_collection,
        older_record,
    )

    assert first_result == INSERT
    assert second_result == UNCHANGED

    assert mongo_collection.count_documents({}) == 1

    saved = mongo_collection.find_one(
        {"order_id": "طلب-100001"}
    )

    assert saved["version"] == 2
    assert saved["status"] == "shipped"