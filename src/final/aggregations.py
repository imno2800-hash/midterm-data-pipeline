"""خمسة تقارير تجميع مستقلة (بند 2 من متطلبات المشروع النهائي)."""
from __future__ import annotations
import argparse
import json
from datetime import datetime
from pathlib import Path
from src.final.common import make_jsonable, open_db, validated

QUALITY_OK = {"$in": ["valid", "corrected"]}


def agg(db, pipeline):
    """تنفيذ aggregation آمن ذاكرياً لأي حجم بيانات (allowDiskUse)."""
    return list(validated(db).aggregate(pipeline, allowDiskUse=True))


def best_customers(db, limit=20):
    """أفضل العملاء من حيث إجمالي الإنفاق."""
    pipeline = [
        {"$match": {"quality_status": QUALITY_OK}},
        {"$group": {
            "_id": "$customer_id",
            "customer_name": {"$first": "$customer_name"},
            "customer_email": {"$first": "$customer_email"},
            "total_spent": {"$sum": "$total_amount"},
            "order_count": {"$sum": 1},
            "avg_order_value": {"$avg": "$total_amount"},
            "first_order": {"$min": "$order_date"},
            "last_order": {"$max": "$order_date"}}},
        {"$sort": {"total_spent": -1}},
        {"$limit": limit},
    ]
    results = agg(db, pipeline)
    return {"name": "best_customers",
            "description": f"أفضل {limit} عميلاً من حيث إجمالي الإنفاق",
            "count": len(results), "results": make_jsonable(results)}


def sales_by_city(db, limit=30):
    """المبيعات حسب المدينة — عدّ مميز بمرحلتين (بدون $addToSet)."""
    pipeline = [
        {"$match": {"quality_status": QUALITY_OK}},
        {"$group": {"_id": {"city": "$city", "cid": "$customer_id"},
                    "sales": {"$sum": "$total_amount"},
                    "orders": {"$sum": 1}}},
        {"$group": {"_id": "$_id.city",
                    "total_sales": {"$sum": "$sales"},
                    "order_count": {"$sum": "$orders"},
                    "unique_customers_count": {"$sum": 1}}},
        {"$addFields": {"avg_order_value": {"$divide": ["$total_sales", "$order_count"]}}},
        {"$sort": {"total_sales": -1}},
        {"$limit": limit},
    ]
    results = agg(db, pipeline)
    return {"name": "sales_by_city",
            "description": f"المبيعات حسب المدينة (أعلى {limit} مدينة)",
            "count": len(results), "results": make_jsonable(results)}


def sales_by_period(db):
    """المبيعات الشهرية — عدّ مميز بمرحلتين (بدون $addToSet)."""
    pipeline = [
        {"$match": {"quality_status": QUALITY_OK}},
        {"$group": {"_id": {"month": {"$substr": ["$order_date", 0, 7]},
                            "cid": "$customer_id"},
                    "sales": {"$sum": "$total_amount"},
                    "orders": {"$sum": 1}}},
        {"$group": {"_id": "$_id.month",
                    "total_sales": {"$sum": "$sales"},
                    "order_count": {"$sum": "$orders"},
                    "unique_customers_count": {"$sum": 1}}},
        {"$addFields": {"avg_order_value": {"$divide": ["$total_sales", "$order_count"]}}},
        {"$sort": {"_id": 1}},
    ]
    results = agg(db, pipeline)
    return {"name": "sales_by_period",
            "description": "المبيعات الشهرية (جميع الأشهر المتاحة)",
            "count": len(results), "results": make_jsonable(results)}


def top_products(db, limit=20):
    """المنتجات الأكثر إيراداً (من items عبر $unwind)."""
    pipeline = [
        {"$match": {"quality_status": QUALITY_OK}},
        {"$unwind": "$items"},
        {"$group": {
            "_id": {"sku": "$items.sku", "name": "$items.name"},
            "total_quantity_sold": {"$sum": "$items.qty"},
            "total_revenue": {"$sum": {"$multiply": ["$items.qty", "$items.unit_price"]}},
            "orders_containing": {"$sum": 1},
            "avg_unit_price": {"$avg": "$items.unit_price"}}},
        {"$sort": {"total_revenue": -1}},
        {"$limit": limit},
    ]
    results = agg(db, pipeline)
    for r in results:
        r["sku"] = (r.get("_id") or {}).get("sku")
        r["product_name"] = (r.get("_id") or {}).get("name")
        r.pop("_id", None)
    return {"name": "top_products",
            "description": f"أفضل {limit} منتجاً من حيث الإيرادات",
            "count": len(results), "results": make_jsonable(results)}


def requests_distribution(db):
    """توزيع الطلبات حسب الحالة وطريقة الدفع وحالة الدفع."""
    by_status = agg(db, [
        {"$group": {"_id": "$status", "count": {"$sum": 1},
                    "total_amount": {"$sum": "$total_amount"}}},
        {"$sort": {"count": -1}}])
    by_payment = agg(db, [
        {"$group": {"_id": "$payment_method", "count": {"$sum": 1},
                    "total_amount": {"$sum": "$payment_amount"}}},
        {"$sort": {"count": -1}}])
    by_payment_status = agg(db, [
        {"$group": {"_id": "$payment_status", "count": {"$sum": 1},
                    "total_amount": {"$sum": "$payment_amount"}}},
        {"$sort": {"count": -1}}])
    return {"name": "requests_distribution",
            "description": "توزيع الطلبات حسب الحالة وطريقة الدفع وحالة الدفع",
            "by_status": make_jsonable(by_status),
            "by_payment_method": make_jsonable(by_payment),
            "by_payment_status": make_jsonable(by_payment_status)}


AGGREGATIONS = {
    "best_customers": best_customers,
    "sales_by_city": sales_by_city,
    "sales_by_period": sales_by_period,
    "top_products": top_products,
    "requests_distribution": requests_distribution,
}


def run_all_aggregations(db):
    results = {}
    for name, func in AGGREGATIONS.items():
        print(f"[aggregation] تشغيل: {name} ...", flush=True)
        results[name] = func(db)
        print(f"[aggregation] {name}: OK", flush=True)
    return results


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--name", default=None, help="تشغيل تقرير محدد بالاسم")
    a = ap.parse_args()
    client, db = open_db()
    try:
        if a.name:
            if a.name not in AGGREGATIONS:
                raise SystemExit(f"[error] تقرير غير معروف: {a.name} — المتاح: {list(AGGREGATIONS)}")
            print(json.dumps(make_jsonable(AGGREGATIONS[a.name](db)),
                             ensure_ascii=False, indent=2), flush=True)
            return
        results = run_all_aggregations(db)
        out = Path("reports") / "final"
        out.mkdir(parents=True, exist_ok=True)
        out_file = out / "aggregation_reports.json"
        out_file.write_text(json.dumps(
            {"generated_at": datetime.utcnow().isoformat(),
             "reports": make_jsonable(results)},
            ensure_ascii=False, indent=2), encoding="utf-8")
        print(f"[aggregation] حُفظت التقارير -> {out_file}", flush=True)
    finally:
        client.close()


if __name__ == "__main__":
    main()