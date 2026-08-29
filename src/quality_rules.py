"""قواعد التنظيف والتحقق والتصنيف + Audit Trail. مرجع واحد للمحركين."""
from __future__ import annotations
import json, re
from datetime import datetime

AR, FA, LAT = "٠١٢٣٤٥٦٧٨٩", "۰۱۲۳۴۵۶۷۸۹", "0123456789"

STATUS_MAP = {"مؤكد": "مؤكد", "دكؤم": "مؤكد", "موءكد": "مؤكد",
              "قيد الانتظار": "قيد الانتظار", "في الانتظار": "قيد الانتظار",
              "مكتمل": "مكتمل", "تم الاكتمال": "مكتمل", "ملغي": "ملغي", "ملغى": "ملغي", "جديد": "جديد"}
PAYMENT_MAP = {"مدفوع": "مدفوع", "عوفدم": "مدفوع", "تم الدفع": "مدفوع",
               "الدفع تم": "مدفوع", "غير مدفوع": "غير مدفوع", "معلق": "معلق"}
DELIVERY_MAP = {"سريع": "سريع", "توصيل سريع": "سريع", "عادي": "عادي", "توصيل عادي": "عادي"}

def to_latin_digits(s: str) -> str:
    return s.translate(str.maketrans(AR + FA, LAT * 2))

def _trim(v) -> str:
    return "" if v is None else str(v).strip()

PRICE_WORDS = {"ألف": 1000, "الف": 1000, "آلاف": 1000, "الاف": 1000,
               "ألفين": 2000, "الفين": 2000, "مئة": 100, "مائة": 100,
               "خمسمئة": 500, "خمسمائة": 500,
               "ثلاثة آلاف": 3000, "خمسة آلاف": 5000, "خمسة الاف": 5000,
               "عشرة آلاف": 10000}
ONES = {"واحد": 1, "اثنين": 2, "ثلاثة": 3, "ثلاث": 3, "اربعة": 4, "أربعة": 4,
        "خمسة": 5, "ستة": 6, "سبعة": 7, "ثمانية": 8, "تسعة": 9, "عشرة": 10}

def _words_price(s):
    s = s.strip()
    if not s: return None
    if s in PRICE_WORDS: return float(PRICE_WORDS[s])
    if s in ONES: return float(ONES[s])
    m = re.fullmatch(r"(\S+)\s+(ألف|الف|آلاف|الاف)", s)
    if m:
        head = m.group(1)
        if head in ONES: return float(ONES[head] * 1000)
        if head.isdigit(): return float(int(head) * 1000)
    return None

def clean_number(value):
    """يرجع (float|None, changed). changed=True فقط إذا تغيّرت القيمة دلالياً."""
    if value is None: return None, False
    s = str(value).strip()
    if not s: return None, False
    t = to_latin_digits(s)
    w = _words_price(t)                      # «خمسة آلاف» → 5000
    if w is not None: return w, True
    m = re.fullmatch(r"([0-9]+)\s*(ألف|الف|آلاف|الاف)", t.strip())   # «5 آلاف»
    if m: return float(int(m.group(1)) * 1000), True
    low = t.lower()
    for cur in ("ريال يمني", "ريال", "ر.ي", "yer"):
        low = low.replace(cur, "")
    compact = low.replace(",", "").replace(" ", "")
    try:
        return float(compact), (compact != s)
    except ValueError:
        return None, False
def normalize_date(value):
    """يرجع (iso, changed, ok)."""
    s = to_latin_digits(_trim(value))
    if not s: return None, False, False
    variants = {s, s.replace("/", "-"), s.replace(" ", "T"), s.replace("/", "-").replace(" ", "T")}
    for v in variants:
        for fmt in ("%Y-%m-%dT%H:%M:%S", "%Y-%m-%d", "%d-%m-%Y"):
            try:
                dt = datetime.strptime(v, fmt)
            except ValueError:
                continue
            if not (2000 <= dt.year <= 2026): return None, False, False
            iso = dt.isoformat()
            return iso, (iso != str(value)), True
    return None, False, False

def normalize_phone(value):
    s = to_latin_digits(_trim(value))
    t = re.sub(r"[\s\-()]", "", s)
    if t.startswith("+967"): t = t[1:]
    elif t.startswith("00967"): t = "967" + t[3:]
    return t, (t != str(value or "")), bool(re.fullmatch(r"(967)?7[0-9]{8}", t))

def parse_items(value):
    s = _trim(value)
    if not s: return None, "EMPTY_ITEMS"
    try:
        items = json.loads(s)
    except Exception:
        return None, "CORRUPTED_ITEMS_JSON"
    if not isinstance(items, list) or not items: return None, "EMPTY_ITEMS"
    clean = []
    for it in items:
        if not isinstance(it, dict): return None, "CORRUPTED_ITEMS_JSON"
        qty, _ = clean_number(it.get("qty"))
        price, _ = clean_number(it.get("unit_price"))
        if qty is None or price is None: return None, "UNKNOWN_PRICE"
        if qty < 0 or price < 0: return None, "AMBIGUOUS_NEGATIVE_VALUE"
        clean.append({"sku": _trim(it.get("sku")), "name": _trim(it.get("name")),
                      "qty": int(qty), "unit_price": price})
    return clean, None

def validate_record(rec, seen_ids=None):
    corrections, errors, details, out = [], [], [], {}

    def fix(field, new, rule, changed):
        out[field] = new
        if changed:
            corrections.append({"field": field, "original_value": rec.get(field),
                                "corrected_value": new, "rule_code": rule})

    def fail(code, msg):
        errors.append(code); details.append(msg)

    oid = to_latin_digits(_trim(rec.get("order_id")))
    if not oid: fail("MISSING_ORDER_ID", "order_id مفقود")
    out["order_id"] = oid

    cid = to_latin_digits(_trim(rec.get("customer_id")))
    if not cid: fail("MISSING_CUSTOMER_ID", "customer_id مفقود")
    out["customer_id"] = cid

    iso, dchg, dok = normalize_date(rec.get("order_date"))
    if not dok: fail("INVALID_IMPOSSIBLE_DATE", f"تاريخ غير منطقي: {rec.get('order_date')}")
    else: fix("order_date", iso, "DATE_NORMALIZATION", dchg)

    for field, mapping in (("status", STATUS_MAP), ("payment_status", PAYMENT_MAP),
                           ("delivery_type", DELIVERY_MAP)):
        raw_v = rec.get(field) or ""
        nv = mapping.get(_trim(raw_v), _trim(raw_v))
        fix(field, nv, "SYNONYMS_TRIM", nv != raw_v)

    for field in ("customer_name", "city", "district"):
        raw_v = rec.get(field) or ""
        fix(field, _trim(raw_v), "SYNONYMS_TRIM", _trim(raw_v) != raw_v)

    ph, pchg, pok = normalize_phone(rec.get("customer_phone"))
    if pok: fix("customer_phone", ph, "PHONE_NORMALIZATION", pchg)
    else: out["customer_phone"] = _trim(rec.get("customer_phone"))

    em = _trim(rec.get("customer_email"))
    em_fix = re.sub(r"@{2,}", "@", re.sub(r"\.{2,}", ".", em))
    fix("customer_email", em_fix, "EMAIL_REPEATED_SYMBOLS", em_fix != em)

    fix("currency", "YER", "CURRENCY_NORMALIZATION", _trim(rec.get("currency")) != "YER")

    dc, dc_chg = clean_number(rec.get("delivery_cost"))
    if dc is None: dc = 0.0
    fix("delivery_cost", dc, "THOUSANDS_SEPARATOR", dc_chg)

    pa, pa_chg = clean_number(rec.get("payment_amount"))
    ta, ta_chg = clean_number(rec.get("total_amount"))
    if pa is not None and pa < 0: fail("AMBIGUOUS_NEGATIVE_VALUE", "payment_amount سالب")
    if ta is not None and ta < 0: fail("AMBIGUOUS_NEGATIVE_VALUE", "total_amount سالب")
    fix("payment_amount", pa, "THOUSANDS_SEPARATOR", pa_chg)
    fix("total_amount", ta, "THOUSANDS_SEPARATOR", ta_chg)

    items, ierr = parse_items(rec.get("items_json"))
    if ierr:
        fail(ierr, f"items_json: {ierr}")
    else:
        out["items"] = items
        expected = round(sum(i["qty"] * i["unit_price"] for i in items) + dc, 2)
        if ta is None or abs(ta - expected) > 0.01:
            fix("total_amount", expected, "ORDER_TOTAL_RECHECK", True)
            fix("payment_amount", expected, "ORDER_TOTAL_RECHECK", True)

    if rec.get("version") not in (None, ""):
        try: out["version"] = int(to_latin_digits(str(rec["version"])))
        except ValueError: pass
    if rec.get("updated_at"): out["updated_at"] = _trim(rec.get("updated_at"))

    if seen_ids is not None and oid:
        if oid in seen_ids: fail("DUPLICATE_ORDER_ID", f"order_id مكرر ضمن الدفعة: {oid}")
        else: seen_ids.add(oid)

    if errors:
        if len(errors) >= 2:
            errors.append("MULTIPLE_CONFLICTING_ERRORS")
            details.append("أخطاء متعددة متعارضة تمنع التصحيح الآمن")
        return {"quality_status": "quarantined", "normalized_record": out,
                "corrections": corrections, "error_codes": errors, "error_details": details}
    return {"quality_status": "corrected" if corrections else "valid",
            "normalized_record": out, "corrections": corrections,
            "error_codes": [], "error_details": []}

def validate_records(records):
    seen = set()
    return [validate_record(r, seen) for r in records]