# tests/test_classification.py
from src.quality_rules import validate_records

BASE = {"order_id": "X1", "customer_id": "c1", "order_date": "2025-02-01T00:00:00",
        "status": "مؤكد", "currency": "YER",
        "items_json": '[{"sku":"SKU-1","name":"م","qty":2,"unit_price":1000}]',
        "delivery_cost": "500", "total_amount": "2500"}

def test_valid(): assert validate_records([dict(BASE)])[0]["quality_status"] == "valid"
def test_corrected():
    r = validate_records([{**BASE, "total_amount": "٢٥٠٠"}])[0]
    assert r["quality_status"] == "corrected" and r["corrections"]
def test_quarantine_missing_id():
    assert validate_records([{**BASE, "order_id": ""}])[0]["quality_status"] == "quarantined"
def test_quarantine_corrupted_items():
    assert validate_records([{**BASE, "items_json": "[{"}])[0]["quality_status"] == "quarantined"
def test_quarantine_negative_qty():
    assert validate_records([{**BASE, "items_json": '[{"sku":"s","name":"n","qty":-2,"unit_price":1}]'}])[0]["quality_status"] == "quarantined"
def test_duplicate_within_batch():
    res = validate_records([dict(BASE), dict(BASE)])
    assert res[1]["quality_status"] == "quarantined" and "DUPLICATE_ORDER_ID" in res[1]["error_codes"]