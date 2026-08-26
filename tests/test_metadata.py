from datetime import datetime

import pytest

from src.mongo_setup import (
    get_database,
    get_mongo_client,
    get_watermark,
    save_pipeline_metadata,
    save_watermark,
)


@pytest.fixture
def mongo_database():
    """
    Create a temporary metadata database.
    """

    client = get_mongo_client()

    try:
        client.admin.command("ping")

        database = client[
            "midterm_data_pipeline_test"
        ]

        database[
            "pipeline_metadata"
        ].drop()

        yield database

    except Exception as exc:
        pytest.fail(
            f"MongoDB test setup failed: {exc}"
        )

    finally:
        database[
            "pipeline_metadata"
        ].drop()

        client.close()


def test_save_pipeline_metadata(
    mongo_database,
):
    metrics = {
        "run_id": "run-001",
        "status": "SUCCESS",
        "records_processed": 10,
        "records_inserted": 5,
        "records_updated": 3,
        "records_unchanged": 2,
        "records_failed": 0,
    }

    save_pipeline_metadata(
        mongo_database,
        metrics,
    )

    document = (
        mongo_database[
            "pipeline_metadata"
        ].find_one(
            {"run_id": "run-001"}
        )
    )

    assert document is not None
    assert document["status"] == "SUCCESS"
    assert document["records_processed"] == 10
    assert "created_at" in document


def test_save_pipeline_metadata_requires_run_id(
    mongo_database,
):
    metrics = {
        "status": "SUCCESS",
        "records_processed": 10,
    }

    with pytest.raises(ValueError):
        save_pipeline_metadata(
            mongo_database,
            metrics,
        )


def test_save_and_get_watermark(
    mongo_database,
):
    watermark = (
        5,
        datetime.fromisoformat(
            "2025-01-05T10:00:00"
        ),
    )

    save_watermark(
        mongo_database,
        watermark,
    )

    result = get_watermark(
        mongo_database
    )

    assert result == watermark


def test_get_watermark_when_missing(
    mongo_database,
):
    result = get_watermark(
        mongo_database
    )

    assert result is None


def test_new_watermark_replaces_old_watermark(
    mongo_database,
):
    first_watermark = (
        2,
        datetime.fromisoformat(
            "2025-01-02T10:00:00"
        ),
    )

    second_watermark = (
        5,
        datetime.fromisoformat(
            "2025-01-05T10:00:00"
        ),
    )

    save_watermark(
        mongo_database,
        first_watermark,
    )

    save_watermark(
        mongo_database,
        second_watermark,
    )

    result = get_watermark(
        mongo_database
    )

    assert result == second_watermark