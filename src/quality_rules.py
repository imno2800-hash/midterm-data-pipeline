"""
Data Quality Rules for orders dataset.

This module validates and normalizes individual order records.
It does not write to MongoDB, perform Spark processing,
or perform incremental loading.
"""

import json
import re
from datetime import datetime
from typing import Any


REQUIRED_FIELDS = [
    "order_id",
    "order_date",
    "customer_id",
    "customer_name",
    "customer_phone",
    "customer_email",
]

VALID_STATUSES = {
    "مؤكد",
    "قيد الانتظار",
    "مرتجع",
    "قيد الشحن",
    "تم التسليم",
    "ملغي",
}

VALID_DELIVERY_TYPES = {"سريع", "عادي"}

VALID_PAYMENT_METHODS = {
    "محفظة إلكترونية",
    "بطاقة",
    "نقدًا عند التسليم",
}

VALID_PAYMENT_STATUSES = {
    "تم الدفع",
    "بانتظار الدفع",
    "قيد الدفع",
}

VALID_CURRENCIES = {"YER"}

REQUIRED_ITEM_FIELDS = {
    "sku",
    "name",
    "qty",
    "unit_price",
    "total",
}

NUMERIC_FIELDS = [
    "delivery_cost",
    "payment_amount",
    "total_amount",
]

AMOUNT_TOLERANCE = 0.01

ARABIC_DIGITS = str.maketrans(
    "٠١٢٣٤٥٦٧٨٩",
    "0123456789",
)

EMAIL_PATTERN = re.compile(
    r"^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}$"
)


def normalize_arabic_digits(value: Any) -> Any:
    """Convert Arabic-Indic digits and decimal symbols."""
    if not isinstance(value, str):
        return value

    value = value.translate(ARABIC_DIGITS)
    value = value.replace("٫", ".")
    value = value.replace("٬", ",")

    return value


def normalize_text(value: Any) -> Any:
    """Remove unnecessary leading/trailing whitespace."""
    if not isinstance(value, str):
        return value

    return value.strip()


def normalize_numeric(value: Any) -> Any:
    """
    Normalize common numeric representations.

    Examples:
        5000.0
        "5000.0"
        "٥٠٠٠٫٠"
        "135,000.00"
    """
    if value is None:
        return None

    if isinstance(value, (int, float)):
        return value

    if not isinstance(value, str):
        return value

    value = normalize_arabic_digits(value.strip())

    if not value:
        return None

    value = value.replace(",", "")

    if not re.fullmatch(r"-?\d+(?:\.\d+)?", value):
        return value

    try:
        number = float(value)
        return int(number) if number.is_integer() else number
    except ValueError:
        return value


def is_valid_iso_datetime(value: Any) -> bool:
    """Validate YYYY-MM-DDTHH:MM:SS."""
    if not isinstance(value, str):
        return False

    try:
        datetime.strptime(
            value.strip(),
            "%Y-%m-%dT%H:%M:%S",
        )
        return True
    except ValueError:
        return False


def is_valid_email(value: Any) -> bool:
    """Basic email validation."""
    if not isinstance(value, str):
        return False

    return bool(EMAIL_PATTERN.fullmatch(value.strip()))


def is_valid_phone(value: Any) -> bool:
    """Accept common Yemen phone representations."""
    if value is None:
        return False

    value = str(value).strip()

    if not value:
        return False

    digits = re.sub(r"\D", "", value)

    return 9 <= len(digits) <= 12


def is_valid_order_id(value: Any) -> bool:
    """Expected order ID format: طلب-123456."""
    if not isinstance(value, str):
        return False

    return bool(re.fullmatch(r"طلب-\d+", value.strip()))


def parse_items_json(value: Any) -> tuple[bool, list]:
    """Parse items_json and ensure the result is a list."""
    if value is None:
        return False, []

    if isinstance(value, list):
        return True, value

    if not isinstance(value, str):
        return False, []

    try:
        parsed = json.loads(value)

        if not isinstance(parsed, list):
            return False, []

        return True, parsed
    except (json.JSONDecodeError, TypeError):
        return False, []


def rule_required_fields(record: dict) -> list[str]:
    errors = []

    for field in REQUIRED_FIELDS:
        value = record.get(field)

        if value is None:
            errors.append(f"Q01_MISSING_{field.upper()}")
        elif isinstance(value, str) and not value.strip():
            errors.append(f"Q01_MISSING_{field.upper()}")

    return errors


def rule_order_id(record: dict) -> list[str]:
    errors = []
    value = record.get("order_id")

    if value is None:
        return errors

    if not isinstance(value, str):
        return ["Q02_INVALID_ORDER_ID_TYPE"]

    if value != value.strip():
        errors.append("Q02_ORDER_ID_WHITESPACE")

    if not is_valid_order_id(value):
        errors.append("Q02_INVALID_ORDER_ID")

    return errors


def rule_duplicate_order_id(
    record: dict,
    duplicate_order_ids: set[str] | None = None,
) -> list[str]:
    if not duplicate_order_ids:
        return []

    order_id = record.get("order_id")

    if order_id is None:
        return []

    if str(order_id).strip() in duplicate_order_ids:
        return ["Q03_DUPLICATE_ORDER_ID"]

    return []


def rule_order_date(record: dict) -> list[str]:
    value = record.get("order_date")

    if value is None:
        return []

    if not is_valid_iso_datetime(value):
        return ["Q04_INVALID_ORDER_DATE"]

    return []


def rule_email(record: dict) -> list[str]:
    value = record.get("customer_email")

    if value is None:
        return []

    if not is_valid_email(value):
        return ["Q05_INVALID_EMAIL"]

    return []


def rule_phone(record: dict) -> list[str]:
    value = record.get("customer_phone")

    if value is None:
        return []

    if not is_valid_phone(value):
        return ["Q06_INVALID_PHONE"]

    return []


def rule_numeric_fields(record: dict) -> list[str]:
    errors = []

    for field in NUMERIC_FIELDS:
        value = record.get(field)

        if value is None:
            continue

        normalized = normalize_numeric(value)

        if not isinstance(normalized, (int, float)):
            errors.append(f"Q07_INVALID_NUMERIC_{field.upper()}")

    return errors


def rule_enum_values(record: dict) -> list[str]:
    errors = []

    status = normalize_text(record.get("status"))
    if status and status not in VALID_STATUSES:
        errors.append("Q08_INVALID_STATUS")

    delivery_type = normalize_text(record.get("delivery_type"))
    if delivery_type and delivery_type not in VALID_DELIVERY_TYPES:
        errors.append("Q08_INVALID_DELIVERY_TYPE")

    payment_method = normalize_text(record.get("payment_method"))
    if payment_method and payment_method not in VALID_PAYMENT_METHODS:
        errors.append("Q08_INVALID_PAYMENT_METHOD")

    payment_status = normalize_text(record.get("payment_status"))
    if payment_status and payment_status not in VALID_PAYMENT_STATUSES:
        errors.append("Q08_INVALID_PAYMENT_STATUS")

    currency = normalize_text(record.get("currency"))
    if currency and currency not in VALID_CURRENCIES:
        errors.append("Q08_INVALID_CURRENCY")

    return errors


def rule_items_json(record: dict) -> tuple[list[str], list]:
    value = record.get("items_json")
    valid, items = parse_items_json(value)

    if not valid:
        return ["Q09_INVALID_ITEMS_JSON"], []

    if not items:
        return ["Q09_EMPTY_ITEMS"], []

    return [], items


def rule_item_fields(items: list) -> list[str]:
    errors = []

    for index, item in enumerate(items):
        if not isinstance(item, dict):
            errors.append(f"Q10_INVALID_ITEM_OBJECT_{index}")
            continue

        missing_fields = REQUIRED_ITEM_FIELDS - set(item.keys())

        for field in sorted(missing_fields):
            errors.append(
                f"Q10_ITEM_{index}_MISSING_{field.upper()}"
            )

    return errors


def rule_item_quantity(items: list) -> list[str]:
    errors = []

    for index, item in enumerate(items):
        if not isinstance(item, dict) or "qty" not in item:
            continue

        qty = normalize_numeric(item["qty"])

        if not isinstance(qty, (int, float)) or qty <= 0:
            errors.append(f"Q11_INVALID_QTY_{index}")

    return errors


def rule_item_unit_price(items: list) -> list[str]:
    errors = []

    for index, item in enumerate(items):
        if not isinstance(item, dict) or "unit_price" not in item:
            continue

        price = normalize_numeric(item["unit_price"])

        if not isinstance(price, (int, float)) or price <= 0:
            errors.append(f"Q12_INVALID_UNIT_PRICE_{index}")

    return errors


def rule_item_total(items: list) -> list[str]:
    errors = []

    for index, item in enumerate(items):
        if not isinstance(item, dict) or "total" not in item:
            continue

        total = normalize_numeric(item["total"])

        if not isinstance(total, (int, float)) or total < 0:
            errors.append(f"Q13_INVALID_ITEM_TOTAL_{index}")

    return errors


def rule_item_calculation(items: list) -> list[str]:
    errors = []

    for index, item in enumerate(items):
        if not isinstance(item, dict):
            continue

        if not REQUIRED_ITEM_FIELDS.issubset(item.keys()):
            continue

        qty = normalize_numeric(item["qty"])
        unit_price = normalize_numeric(item["unit_price"])
        total = normalize_numeric(item["total"])

        if not all(
            isinstance(value, (int, float))
            for value in (qty, unit_price, total)
        ):
            continue

        expected_total = qty * unit_price

        if abs(expected_total - total) > AMOUNT_TOLERANCE:
            errors.append(
                f"Q14_ITEM_CALCULATION_MISMATCH_{index}"
            )

    return errors


def rule_order_total(record: dict, items: list) -> list[str]:
    """
    Validate:
        sum(item.total) + delivery_cost == total_amount
    """
    total_amount = normalize_numeric(record.get("total_amount"))
    delivery_cost = normalize_numeric(record.get("delivery_cost"))

    if not isinstance(total_amount, (int, float)):
        return []

    if not isinstance(delivery_cost, (int, float)):
        return []

    item_total_sum = 0.0

    for item in items:
        if not isinstance(item, dict):
            continue

        item_total = normalize_numeric(item.get("total"))

        if isinstance(item_total, (int, float)):
            item_total_sum += item_total

    expected_total = item_total_sum + delivery_cost

    if abs(expected_total - total_amount) > AMOUNT_TOLERANCE:
        return ["Q15_ORDER_TOTAL_MISMATCH"]

    return []


def normalize_record(record: dict) -> dict:
    """Return a normalized copy without modifying the raw record."""
    normalized = dict(record)

    text_fields = [
        "order_id",
        "order_date",
        "status",
        "customer_id",
        "customer_name",
        "customer_phone",
        "customer_email",
        "city",
        "district",
        "delivery_type",
        "payment_method",
        "payment_status",
        "currency",
    ]

    for field in text_fields:
        if field in normalized:
            normalized[field] = normalize_text(normalized[field])

    for field in NUMERIC_FIELDS:
        if field in normalized:
            normalized[field] = normalize_numeric(normalized[field])

    valid, items = parse_items_json(normalized.get("items_json"))

    if valid:
        normalized["items"] = items
        normalized.pop("items_json", None)

    return normalized


def validate_record(
    record: dict,
    duplicate_order_ids: set[str] | None = None,
) -> dict:
    """Apply all quality rules to one order record."""
    errors = []

    errors.extend(rule_required_fields(record))
    errors.extend(rule_order_id(record))
    errors.extend(
        rule_duplicate_order_id(
            record,
            duplicate_order_ids,
        )
    )
    errors.extend(rule_order_date(record))
    errors.extend(rule_email(record))
    errors.extend(rule_phone(record))
    errors.extend(rule_numeric_fields(record))
    errors.extend(rule_enum_values(record))

    items_errors, items = rule_items_json(record)
    errors.extend(items_errors)

    errors.extend(rule_item_fields(items))
    errors.extend(rule_item_quantity(items))
    errors.extend(rule_item_unit_price(items))
    errors.extend(rule_item_total(items))
    errors.extend(rule_item_calculation(items))
    errors.extend(rule_order_total(record, items))

    errors = list(dict.fromkeys(errors))

    return {
        "quality_status": "PASS" if not errors else "FAIL",
        "quality_errors": errors,
        "normalized_record": normalize_record(record),
    }


def find_duplicate_order_ids(records: list[dict]) -> set[str]:
    """Return order IDs occurring more than once."""
    counts: dict[str, int] = {}

    for record in records:
        order_id = record.get("order_id")

        if order_id is None:
            continue

        normalized_id = str(order_id).strip()

        if not normalized_id:
            continue

        counts[normalized_id] = counts.get(normalized_id, 0) + 1

    return {
        order_id
        for order_id, count in counts.items()
        if count > 1
    }


def validate_records(records: list[dict]) -> list[dict]:
    """Validate a batch while applying duplicate detection."""
    duplicate_order_ids = find_duplicate_order_ids(records)

    return [
        validate_record(
            record,
            duplicate_order_ids=duplicate_order_ids,
        )
        for record in records
    ]