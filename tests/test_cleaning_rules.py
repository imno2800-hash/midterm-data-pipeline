# tests/test_cleaning_rules.py
from src.quality_rules import clean_number, normalize_date, normalize_phone, validate_record

def test_arabic_digits():
    assert clean_number("\u0661\u0662\u0663") == (123.0, True)          # ١٢٣
    assert clean_number("\u0665\u0660\u0660\u0660") == (5000.0, True)   # ٥٠٠
def test_currency_words(): assert clean_number("5000 ريال يمني") == (5000.0, True)
def test_thousands(): assert clean_number("125,000.00") == (125000.0, True)
def test_price_words(): assert clean_number("خمسة آلاف") == (5000.0, True)
def test_no_false_correction(): assert clean_number("5000.0") == (5000.0, False)
def test_phone(): v, c, ok = normalize_phone("+967 77 123 4567"); assert ok and v == "967771234567"
def test_date(): iso, _, ok = normalize_date("31-01-2025"); assert ok and iso.startswith("2025-01-31")
def test_impossible_date(): assert normalize_date("2025-13-45")[2] is False
def test_email_audit():
    r = validate_record({"order_id": "1", "customer_id": "c", "order_date": "2025-01-01",
                         "customer_email": "user@@mail..com", "items_json": '[{"sku":"s","name":"n","qty":1,"unit_price":100}]'})
    assert r["quality_status"] == "corrected"
    assert any(c["rule_code"] == "EMAIL_REPEATED_SYMBOLS" for c in r["corrections"])