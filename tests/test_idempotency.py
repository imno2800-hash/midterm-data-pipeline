# tests/test_idempotency.py
from src.mongo_setup import classify_upsert

REC = {"order_id": "1", "version": 1, "updated_at": "2025-01-01T00:00:00"}

def test_first_insert(): i, u, n = classify_upsert({}, [REC]); assert (i, u, n) == ([REC], [], 0)
def test_rerun_unchanged():
    i, u, n = classify_upsert({"1": REC}, [REC]); assert (len(i), u, n) == (0, [], 1)
def test_newer_version_updates():
    newer = {**REC, "version": 2, "updated_at": "2025-06-01T00:00:00"}
    i, u, n = classify_upsert({"1": REC}, [newer]); assert (len(i), len(u), n) == (0, 1, 0)
def test_older_version_ignored():
    older = {**REC, "version": 0, "updated_at": "2024-01-01T00:00:00"}
    i, u, n = classify_upsert({"1": REC}, [older]); assert n == 1