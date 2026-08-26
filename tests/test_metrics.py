from datetime import datetime

import pytest

from src.metrics import (
    PipelineMetrics,
    create_metrics,
)


def test_create_metrics():
    metrics = create_metrics(
        "run-001"
    )

    assert isinstance(
        metrics,
        PipelineMetrics,
    )

    assert metrics.run_id == "run-001"

    assert metrics.status == "RUNNING"

    assert metrics.records_processed == 0

    assert metrics.records_inserted == 0
    assert metrics.records_updated == 0
    assert metrics.records_unchanged == 0
    assert metrics.records_failed == 0

    assert metrics.completed_at is None


def test_record_insert():
    metrics = create_metrics(
        "run-001"
    )

    metrics.record_insert()

    assert metrics.records_inserted == 1
    assert metrics.records_processed == 1


def test_record_update():
    metrics = create_metrics(
        "run-001"
    )

    metrics.record_update()

    assert metrics.records_updated == 1
    assert metrics.records_processed == 1


def test_record_unchanged():
    metrics = create_metrics(
        "run-001"
    )

    metrics.record_unchanged()

    assert metrics.records_unchanged == 1
    assert metrics.records_processed == 1


def test_record_failure():
    metrics = create_metrics(
        "run-001"
    )

    metrics.record_failure()

    assert metrics.records_failed == 1
    assert metrics.records_processed == 1


def test_set_watermark():
    metrics = create_metrics(
        "run-001"
    )

    watermark = (
        5,
        datetime.fromisoformat(
            "2025-01-05T10:00:00"
        ),
    )

    metrics.set_watermark(
        watermark
    )

    assert metrics.watermark_version == 5

    assert (
        metrics.watermark_updated_at
        == "2025-01-05T10:00:00"
    )


def test_set_empty_watermark():
    metrics = create_metrics(
        "run-001"
    )

    metrics.set_watermark(None)

    assert metrics.watermark_version is None
    assert metrics.watermark_updated_at is None


def test_finish():
    metrics = create_metrics(
        "run-001"
    )

    metrics.finish()

    assert metrics.status == "SUCCESS"

    assert metrics.completed_at is not None


def test_finish_failed():
    metrics = create_metrics(
        "run-001"
    )

    metrics.finish(
        status="FAILED"
    )

    assert metrics.status == "FAILED"

    assert metrics.completed_at is not None


def test_to_dict():
    metrics = create_metrics(
        "run-001"
    )

    metrics.record_insert()
    metrics.record_update()
    metrics.record_unchanged()
    metrics.record_failure()

    result = metrics.to_dict()

    assert result["run_id"] == "run-001"

    assert result["records_processed"] == 4

    assert result["records_inserted"] == 1
    assert result["records_updated"] == 1
    assert result["records_unchanged"] == 1
    assert result["records_failed"] == 1

    assert result["status"] == "RUNNING"