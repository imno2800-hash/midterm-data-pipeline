"""
Incremental loading utilities for Path B.

Responsibilities:
- Comparing Delta records with existing records.
- Classifying records as INSERT, UPDATE, or UNCHANGED.
- Comparing version and updated_at metadata.
- Building and applying an incremental watermark.

MongoDB Upsert and Idempotency are handled separately.
"""

from __future__ import annotations

from datetime import datetime
from typing import Any, Mapping


INSERT = "INSERT"
UPDATE = "UPDATE"
UNCHANGED = "UNCHANGED"


def _parse_version(value: Any) -> int:
    """Convert version to an integer."""
    try:
        return int(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"Invalid version value: {value!r}") from exc


def _parse_updated_at(value: Any) -> datetime:
    """Parse an ISO-8601 updated_at value."""
    if not isinstance(value, str) or not value.strip():
        raise ValueError("updated_at must be a non-empty ISO-8601 string.")

    value = value.strip()

    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise ValueError(
            f"Invalid updated_at value: {value!r}"
        ) from exc


def _record_version(record: Mapping[str, Any]) -> tuple[int, datetime]:
    """
    Return the comparison key for a record.

    version is the primary ordering field.
    updated_at is the tie-breaker.
    """
    return (
        _parse_version(record["version"]),
        _parse_updated_at(record["updated_at"]),
    )


def classify_record(
    delta_record: Mapping[str, Any],
    existing_record: Mapping[str, Any] | None,
) -> str:
    """
    Classify one Delta record.

    Rules:
    - No existing record -> INSERT
    - Delta version/timestamp newer -> UPDATE
    - Same version/timestamp -> UNCHANGED
    - Older Delta version/timestamp -> UNCHANGED
    """
    if not delta_record.get("order_id"):
        raise ValueError("Delta record must contain order_id.")

    if existing_record is None:
        return INSERT

    if not existing_record.get("order_id"):
        raise ValueError("Existing record must contain order_id.")

    delta_key = _record_version(delta_record)
    existing_key = _record_version(existing_record)

    if delta_key > existing_key:
        return UPDATE

    return UNCHANGED


def classify_delta(
    delta_records: list[Mapping[str, Any]],
    existing_records: Mapping[str, Mapping[str, Any]],
) -> list[dict[str, Any]]:
    """
    Classify all records in a Delta.

    existing_records must be indexed by order_id.
    """
    results: list[dict[str, Any]] = []

    for delta_record in delta_records:
        order_id = delta_record.get("order_id")

        if not order_id:
            raise ValueError("Delta record must contain order_id.")

        existing_record = existing_records.get(order_id)

        classification = classify_record(
            delta_record,
            existing_record,
        )

        results.append(
            {
                "order_id": order_id,
                "classification": classification,
                "record": dict(delta_record),
            }
        )

    return results


def get_watermark(
    records: list[Mapping[str, Any]],
) -> tuple[int, datetime] | None:
    """
    Return the latest watermark from a set of records.

    The watermark is represented by:

        (version, updated_at)

    The highest version is preferred.
    updated_at is used as a tie-breaker.
    """
    if not records:
        return None

    return max(_record_version(record) for record in records)


def filter_by_watermark(
    records: list[Mapping[str, Any]],
    watermark: tuple[int, datetime] | None,
) -> list[dict[str, Any]]:
    """
    Return only records newer than the supplied watermark.

    If watermark is None, all records are returned.
    """
    if watermark is None:
        return [dict(record) for record in records]

    return [
        dict(record)
        for record in records
        if _record_version(record) > watermark
    ]