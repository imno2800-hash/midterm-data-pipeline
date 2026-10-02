"""خمسة استعلامات تشغيلية صُممت لتستخدم الفهارس (بند 1 النهائي)."""
from __future__ import annotations
import argparse
from src.final.common import make_jsonable, open_db, resolve_params, validated

QUERIES = {
    "orders_by_city": {
        "description": "طلبات مدينة محددة مرتبة بالأحدث",
        "index": "idx_city",
    },
    "orders_in_date_range": {
        "description": "الطلبات ضمن أول 30 يوماً من البيانات (نطاق زمني)",
        "index": "idx_order_date",
    },
    "city_status_orders": {
        "description": "طلبات مدينة بحالة محددة — يخدمه الفهرس المركب",
        "index": "idx_city_status",
    },
    "customer_orders": {
        "description": "سجل طلبات عميل معين",
        "index": "idx_customer_id",
    },
    "city_high_value_orders": {
        "description": "الطلبات عالية القيمة في مدينة (> 1.5× متوسط الإنفاق)",
        "index": "idx_city",
    },
}


def build_query(db, name, params=None):
    p = params or resolve_params(db)
    if name == "orders_by_city":
        flt, opts = {"city": p["city"]}, {"sort": [("order_date", -1)], "limit": 100}
    elif name == "orders_in_date_range":
        flt = {"order_date": {"$gte": p["date_from"], "$lt": p["date_to"]}}
        opts = {"sort": [("order_date", 1)], "limit": 100}
    elif name == "city_status_orders":
        flt, opts = {"city": p["city"], "status": p["status"]}, {"limit": 100}
    elif name == "customer_orders":
        flt, opts = {"customer_id": p["customer_id"]}, {"sort": [("order_date", -1)], "limit": 100}
    elif name == "city_high_value_orders":
        flt = {"city": p["city"], "total_amount": {"$gte": p["amount_threshold"]}}
        opts = {"sort": [("total_amount", -1)], "limit": 100}
    else:
        raise KeyError(f"Unknown query: {name}")
    return flt, opts, p


def execute_query(db, name, params=None):
    flt, opts, p = build_query(db, name, params)
    cur = validated(db).find(flt, {"_id": 0})
    if opts.get("sort"):
        cur = cur.sort(opts["sort"])
    if opts.get("limit"):
        cur = cur.limit(opts["limit"])
    docs = [make_jsonable(d) for d in cur]
    return {"name": name, "description": QUERIES[name]["description"],
            "designed_for_index": QUERIES[name]["index"],
            "params": make_jsonable(p), "returned": len(docs),
            "results": docs[:20]}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--name", default=None)
    a = ap.parse_args()
    client, db = open_db()
    try:
        for n in ([a.name] if a.name else list(QUERIES)):
            r = execute_query(db, n)
            print(f"[query] {n}: returned={r['returned']} "
                  f"index={r['designed_for_index']}", flush=True)
    finally:
        client.close()


if __name__ == "__main__":
    main()