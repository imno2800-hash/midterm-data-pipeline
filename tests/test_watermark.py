from datetime import datetime

from src.incremental_loader import (
    filter_by_watermark,
    get_watermark,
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


def test_get_watermark():
    records = [
        make_record(
            "طلب-100001",
            1,
            "2025-01-01T10:00:00",
        ),
        make_record(
            "طلب-100002",
            3,
            "2025-01-03T10:00:00",
        ),
        make_record(
            "طلب-100003",
            2,
            "2025-01-02T10:00:00",
        ),
    ]

    watermark = get_watermark(records)

    assert watermark == (
        3,
        datetime.fromisoformat("2025-01-03T10:00:00"),
    )


def test_filter_by_watermark():
    records = [
        make_record(
            "طلب-100001",
            1,
            "2025-01-01T10:00:00",
        ),
        make_record(
            "طلب-100002",
            2,
            "2025-01-02T10:00:00",
        ),
        make_record(
            "طلب-100003",
            3,
            "2025-01-03T10:00:00",
        ),
    ]

    watermark = (
        2,
        datetime.fromisoformat("2025-01-02T10:00:00"),
    )

    result = filter_by_watermark(records, watermark)

    assert [record["order_id"] for record in result] == [
        "طلب-100003"
    ]


def test_filter_with_no_watermark_returns_all_records():
    records = [
        make_record(
            "طلب-100001",
            1,
            "2025-01-01T10:00:00",
        ),
        make_record(
            "طلب-100002",
            2,
            "2025-01-02T10:00:00",
        ),
    ]

    result = filter_by_watermark(records, None)

    assert len(result) == 2