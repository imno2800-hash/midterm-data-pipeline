"""
Unit tests for src/quality_rules.py

Run from project root:
    python -m pytest tests/test_cleaning_rules.py -v
"""

import sys
from pathlib import Path

# Allow tests to import src/quality_rules.py
PROJECT_ROOT = Path(__file__).resolve().parents[1]
SRC_DIR = PROJECT_ROOT / "src"

if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from quality_rules import (
    find_duplicate_order_ids,
    normalize_numeric,
    validate_record,
)


def make_valid_record():
    """Create a clean baseline order."""
    return {
        "order_id": "طلب-100001",
        "order_date": "2025-01-12T00:13:00",
        "status": "قيد الانتظار",
        "customer_id": "عميل-1",
        "customer_name": "علي حسين",
        "customer_phone": "714876334",
        "customer_email": "user392083@example.com",
        "city": "لحج",
        "district": "القاهرة",
        "delivery_type": "عادي",
        "delivery_cost": 2000.0,
        "payment_method": "محفظة إلكترونية",
        "payment_status": "بانتظار الدفع",
        "payment_amount": 546500.0,
        "currency": "YER",
        "total_amount": 546500.0,
        "items_json": (
            '[{"sku":"SKU-1010","name":"هاتف سامسونج A54",'
            '"qty":3,"unit_price":181500.0,"total":544500.0}]'
        ),
    }


def test_valid_record_passes():
    record = make_valid_record()

    result = validate_record(record)

    assert result["quality_status"] == "PASS"
    assert result["quality_errors"] == []


def test_invalid_email_is_detected():
    record = make_valid_record()
    record["customer_email"] = "user-without-domain"

    result = validate_record(record)

    assert result["quality_status"] == "FAIL"
    assert "Q05_INVALID_EMAIL" in result["quality_errors"]


def test_missing_customer_id_is_detected():
    record = make_valid_record()
    record["customer_id"] = ""

    result = validate_record(record)

    assert result["quality_status"] == "FAIL"
    assert "Q01_MISSING_CUSTOMER_ID" in result["quality_errors"]


def test_invalid_order_id_is_detected():
    record = make_valid_record()
    record["order_id"] = "100001"

    result = validate_record(record)

    assert result["quality_status"] == "FAIL"
    assert "Q02_INVALID_ORDER_ID" in result["quality_errors"]


def test_order_id_whitespace_is_detected():
    record = make_valid_record()
    record["order_id"] = " طلب-100001"

    result = validate_record(record)

    assert result["quality_status"] == "FAIL"
    assert "Q02_ORDER_ID_WHITESPACE" in result["quality_errors"]


def test_duplicate_order_id_is_detected():
    records = [
        make_valid_record(),
        make_valid_record(),
    ]

    duplicate_ids = find_duplicate_order_ids(records)

    assert "طلب-100001" in duplicate_ids

    result = validate_record(
        records[0],
        duplicate_order_ids=duplicate_ids,
    )

    assert "Q03_DUPLICATE_ORDER_ID" in result["quality_errors"]


def test_invalid_date_is_detected():
    record = make_valid_record()
    record["order_date"] = "28-01-2025 13:59:00"

    result = validate_record(record)

    assert result["quality_status"] == "FAIL"
    assert "Q04_INVALID_ORDER_DATE" in result["quality_errors"]


def test_invalid_phone_is_detected():
    record = make_valid_record()
    record["customer_phone"] = "123"

    result = validate_record(record)

    assert result["quality_status"] == "FAIL"
    assert "Q06_INVALID_PHONE" in result["quality_errors"]


def test_invalid_numeric_value_is_detected():
    record = make_valid_record()
    record["delivery_cost"] = "not-a-number"

    result = validate_record(record)

    assert result["quality_status"] == "FAIL"
    assert "Q07_INVALID_NUMERIC_DELIVERY_COST" in result["quality_errors"]


def test_arabic_numeric_value_is_normalized():
    assert normalize_numeric("٥٠٠٠٫٠") == 5000


def test_invalid_status_is_detected():
    record = make_valid_record()
    record["status"] = "حالة غير موجودة"

    result = validate_record(record)

    assert result["quality_status"] == "FAIL"
    assert "Q08_INVALID_STATUS" in result["quality_errors"]


def test_invalid_json_is_detected():
    record = make_valid_record()
    record["items_json"] = '[{"sku":"SKU-1001"'

    result = validate_record(record)

    assert result["quality_status"] == "FAIL"
    assert "Q09_INVALID_ITEMS_JSON" in result["quality_errors"]


def test_empty_items_is_detected():
    record = make_valid_record()
    record["items_json"] = "[]"

    result = validate_record(record)

    assert result["quality_status"] == "FAIL"
    assert "Q09_EMPTY_ITEMS" in result["quality_errors"]


def test_negative_quantity_is_detected():
    record = make_valid_record()
    record["items_json"] = (
        '[{"sku":"SKU-1010","name":"هاتف سامسونج A54",'
        '"qty":-2,"unit_price":181500.0,"total":-363000.0}]'
    )

    result = validate_record(record)

    assert result["quality_status"] == "FAIL"
    assert any(
        error.startswith("Q11_INVALID_QTY_")
        for error in result["quality_errors"]
    )


def test_item_calculation_mismatch_is_detected():
    record = make_valid_record()
    record["items_json"] = (
        '[{"sku":"SKU-1010","name":"هاتف سامسونج A54",'
        '"qty":2,"unit_price":10000.0,"total":15000.0}]'
    )

    result = validate_record(record)

    assert result["quality_status"] == "FAIL"
    assert "Q14_ITEM_CALCULATION_MISMATCH_0" in result["quality_errors"]


def test_order_total_mismatch_is_detected():
    record = make_valid_record()
    record["total_amount"] = 999999.0

    result = validate_record(record)

    assert result["quality_status"] == "FAIL"
    assert "Q15_ORDER_TOTAL_MISMATCH" in result["quality_errors"]


def test_raw_record_is_not_modified():
    record = make_valid_record()
    original_order_id = record["order_id"]
    original_delivery_cost = record["delivery_cost"]

    validate_record(record)

    assert record["order_id"] == original_order_id
    assert record["delivery_cost"] == original_delivery_cost