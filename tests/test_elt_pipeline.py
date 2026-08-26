import pytest

from src.elt_pipeline import run_elt_pipeline
from src.mongo_setup import get_mongo_client


TEST_DATABASE_NAME = (
    "midterm_data_pipeline_elt_test"
)


def make_record(
    order_id: str,
    version: int,
    updated_at: str,
    status: str,
) -> dict:
    return {
        "order_id": order_id,
        "version": version,
        "updated_at": updated_at,
        "status": status,
    }


@pytest.fixture
def mongo_database():

    client = get_mongo_client()

    client.admin.command("ping")

    database = client[
        TEST_DATABASE_NAME
    ]

    database[
        "orders_validated"
    ].drop()

    database[
        "pipeline_metadata"
    ].drop()

    database[
        "orders_validated"
    ].create_index(
        [("order_id", 1)],
        unique=True,
        name="unique_order_id",
    )

    yield database

    database[
        "orders_validated"
    ].drop()

    database[
        "pipeline_metadata"
    ].drop()

    client.close()


def test_initial_load(
    mongo_database,
):

    records = [
        make_record(
            "طلب-test-001",
            1,
            "2025-01-01T10:00:00",
            "confirmed",
        ),
        make_record(
            "طلب-test-002",
            1,
            "2025-01-01T11:00:00",
            "confirmed",
        ),
    ]

    result = run_elt_pipeline(
        records,
        "initial-test-001",
        database=mongo_database,
    )

    assert result["status"] == "SUCCESS"

    assert result["records_processed"] == 2

    assert result["records_inserted"] == 2

    assert result["records_updated"] == 0

    assert result["records_unchanged"] == 0

    assert (
        mongo_database[
            "orders_validated"
        ].count_documents({})
        == 2
    )


def test_delta_contains_update_and_insert(
    mongo_database,
):

    # Initial Load
    initial_records = [
        make_record(
            "طلب-test-003",
            1,
            "2025-01-01T10:00:00",
            "confirmed",
        ),
        make_record(
            "طلب-test-004",
            1,
            "2025-01-01T11:00:00",
            "confirmed",
        ),
    ]

    initial_result = run_elt_pipeline(
        initial_records,
        "initial-test-002",
        database=mongo_database,
    )

    assert (
        initial_result["records_inserted"]
        == 2
    )

    # Delta:
    # one UPDATE + one INSERT
    delta_records = [
        make_record(
            "طلب-test-003",
            2,
            "2025-01-02T10:00:00",
            "shipped",
        ),
        make_record(
            "طلب-test-005",
            1,
            "2025-01-02T11:00:00",
            "confirmed",
        ),
    ]

    delta_result = run_elt_pipeline(
        delta_records,
        "delta-test-001",
        database=mongo_database,
    )

    assert (
        delta_result["records_processed"]
        == 2
    )

    assert (
        delta_result["records_inserted"]
        == 1
    )

    assert (
        delta_result["records_updated"]
        == 1
    )

    assert (
        delta_result["records_unchanged"]
        == 0
    )

    # Business records:
    # 2 initial + 1 new = 3
    assert (
        mongo_database[
            "orders_validated"
        ].count_documents({})
        == 3
    )

    updated_record = (
        mongo_database[
            "orders_validated"
        ].find_one(
            {
                "order_id": "طلب-test-003"
            }
        )
    )

    assert updated_record is not None

    assert updated_record["version"] == 2

    assert (
        updated_record["status"]
        == "shipped"
    )


def test_same_delta_is_idempotent(
    mongo_database,
):

    # Initial Load
    initial_records = [
        make_record(
            "طلب-test-006",
            1,
            "2025-01-01T10:00:00",
            "confirmed",
        ),
    ]

    run_elt_pipeline(
        initial_records,
        "initial-test-003",
        database=mongo_database,
    )

    # First Delta
    delta_records = [
        make_record(
            "طلب-test-006",
            2,
            "2025-01-02T10:00:00",
            "shipped",
        ),
        make_record(
            "طلب-test-007",
            1,
            "2025-01-02T11:00:00",
            "confirmed",
        ),
    ]

    first_delta = run_elt_pipeline(
        delta_records,
        "delta-test-002",
        database=mongo_database,
    )

    assert (
        first_delta["records_inserted"]
        == 1
    )

    assert (
        first_delta["records_updated"]
        == 1
    )

    assert (
        first_delta["records_unchanged"]
        == 0
    )

    # Count after first Delta
    count_after_first_delta = (
        mongo_database[
            "orders_validated"
        ].count_documents({})
    )

    # Same Delta again
    second_delta = run_elt_pipeline(
        delta_records,
        "delta-test-003",
        database=mongo_database,
    )

    assert (
        second_delta["records_inserted"]
        == 0
    )

    assert (
        second_delta["records_updated"]
        == 0
    )

    assert (
        second_delta["records_unchanged"]
        == 0
    )

    assert (
        second_delta["records_processed"]
        == 0
    )

    # Business count must not increase
    count_after_second_delta = (
        mongo_database[
            "orders_validated"
        ].count_documents({})
    )

    assert (
        count_after_second_delta
        == count_after_first_delta
    )

    # Final state must remain version 2
    updated_record = (
        mongo_database[
            "orders_validated"
        ].find_one(
            {
                "order_id": "طلب-test-006"
            }
        )
    )

    assert updated_record is not None

    assert updated_record["version"] == 2

    assert (
        updated_record["status"]
        == "shipped"
    )