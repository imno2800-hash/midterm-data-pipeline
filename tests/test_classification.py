from src.incremental_loader import (
    INSERT,
    UPDATE,
    UNCHANGED,
    classify_delta,
    classify_record,
)


def make_record(
    order_id: str,
    version: int,
    updated_at: str,
) -> dict:
    return {
        "order_id": order_id,
        "version": version,
        "updated_at": updated_at,
    }


def test_missing_order_is_insert():
    delta = make_record(
        "طلب-100001",
        1,
        "2025-01-01T10:00:00",
    )

    assert classify_record(delta, None) == INSERT


def test_newer_version_is_update():
    existing = make_record(
        "طلب-100001",
        1,
        "2025-01-01T10:00:00",
    )

    delta = make_record(
        "طلب-100001",
        2,
        "2025-01-02T10:00:00",
    )

    assert classify_record(delta, existing) == UPDATE


def test_same_version_and_timestamp_is_unchanged():
    existing = make_record(
        "طلب-100001",
        2,
        "2025-01-02T10:00:00",
    )

    delta = make_record(
        "طلب-100001",
        2,
        "2025-01-02T10:00:00",
    )

    assert classify_record(delta, existing) == UNCHANGED


def test_older_version_is_unchanged():
    existing = make_record(
        "طلب-100001",
        2,
        "2025-01-02T10:00:00",
    )

    delta = make_record(
        "طلب-100001",
        1,
        "2025-01-01T10:00:00",
    )

    assert classify_record(delta, existing) == UNCHANGED


def test_same_version_newer_timestamp_is_update():
    existing = make_record(
        "طلب-100001",
        2,
        "2025-01-02T10:00:00",
    )

    delta = make_record(
        "طلب-100001",
        2,
        "2025-01-02T11:00:00",
    )

    assert classify_record(delta, existing) == UPDATE


def test_classify_delta():
    existing_records = {
        "طلب-100001": make_record(
            "طلب-100001",
            1,
            "2025-01-01T10:00:00",
        ),
        "طلب-100002": make_record(
            "طلب-100002",
            2,
            "2025-01-02T10:00:00",
        ),
    }

    delta_records = [
        make_record(
            "طلب-100003",
            1,
            "2025-01-03T10:00:00",
        ),
        make_record(
            "طلب-100001",
            2,
            "2025-01-04T10:00:00",
        ),
        make_record(
            "طلب-100002",
            2,
            "2025-01-02T10:00:00",
        ),
    ]

    results = classify_delta(
        delta_records,
        existing_records,
    )

    assert [r["classification"] for r in results] == [
        INSERT,
        UPDATE,
        UNCHANGED,
    ]