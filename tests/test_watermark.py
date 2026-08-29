# tests/test_watermark.py
from src.incremental_loader import filter_by_watermark, max_updated_at

R = [{"order_id": "a", "updated_at": "2025-01-01"}, {"order_id": "b", "updated_at": "2025-08-01"}]

def test_filter(): assert [r["order_id"] for r in filter_by_watermark(R, "2025-06-01")] == ["b"]
def test_no_watermark(): assert len(filter_by_watermark(R, None)) == 2
def test_max(): assert max_updated_at(R) == "2025-08-01"