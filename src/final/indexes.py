"""الفهارس الثانوية مع توثيق سبب كل اختيار (مطلوب في الوثيقة)."""
from __future__ import annotations
from src.final.common import validated

INDEXES = {
    "idx_city": {
        "keys": [("city", 1)],
        "reason": "تصفية بالمساواة على المدينة تتكرر في أكثر من استعلام؛ "
                  "تحوّل COLLSCAN إلى IXSCAN مباشرة.",
    },
    "idx_order_date": {
        "keys": [("order_date", 1)],
        "reason": "النطاقات الزمنية ($gte/$lt) تحتاج حقلاً مرتباً؛ "
                  "الفهرس يلغي فرزاً إضافياً عند الترتيب التصاعدي.",
    },
    "idx_city_status": {
        "keys": [("city", 1), ("status", 1)],
        "reason": "فهرس مركب (Compound) يغطي حقلَي تصفية بالمساواة معاً؛ "
                  "MongoDB نادراً ما يدمج فهرسين منفصلين، فالمركب أضمن وأسرع.",
    },
    "idx_customer_id": {
        "keys": [("customer_id", 1)],
        "reason": "«سجل طلبات عميل» بحث مساواة نموذجي؛ بدونه فحص كامل للجدول.",
    },
}
# ملاحظة: لا نلمس أبداً الفهرس الفريد unique_order_id


def create_all_indexes(db, quiet=False):
    coll = validated(db)
    for name, spec in INDEXES.items():
        coll.create_index(spec["keys"], name=name)
        if not quiet:
            print(f"[index] created {name} keys={spec['keys']}", flush=True)
    return list(INDEXES)


def drop_secondary_indexes(db, quiet=False):
    coll = validated(db)
    for name in INDEXES:
        try:
            coll.drop_index(name)
            if not quiet:
                print(f"[index] dropped {name}", flush=True)
        except Exception:
            pass