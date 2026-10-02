"""عروض مادية (Materialized Views) بتحديث تزايدي صحيح — بند 3 النهائي.

العرضان: daily_sales_summary و top_products_summary.
آلية التحديث التزايدي (بدون إعادة بناء من الصفر):
- لكل عرض watermark (آخر order_date معالج) محفوظ في mv_metadata.
- عند refresh: نجلب السجلات الأحدث من الـ watermark فقط.
- نستخرج «المجموعات المتأثرة» (الأيام / SKUs الواردة في السجلات الجديدة).
- نعيد حساب هذه المجموعات فقط من orders_validated ونستبدلها بـ upsert.
- نرفع الـ watermark إلى أعلى order_date معالج.
"""
from __future__ import annotations
import argparse
import json
from datetime import datetime, timezone
from src.final.common import make_jsonable, open_db, validated


def _now():
    return datetime.now(timezone.utc).isoformat()


class MaterializedViewManager:
    def __init__(self, db):
        self.db = db
        self.meta = db["mv_metadata"]
        self.daily = db["daily_sales_summary"]
        self.products = db["top_products_summary"]
        self._ensure_indexes()

    def _ensure_indexes(self):
        self.daily.create_index([("date", 1)], name="uq_date", unique=True)
        self.products.create_index([("sku", 1)], name="uq_sku", unique=True)

    # ---------------- watermark ----------------
    def get_watermark(self, view):
        doc = self.meta.find_one({"_id": view}, {"watermark": 1})
        return doc["watermark"] if doc else None

    def set_watermark(self, view, watermark, stats):
        self.meta.update_one({"_id": view},
                             {"$set": {"watermark": watermark,
                                       "last_refresh_at": _now(), **stats}},
                             upsert=True)

    def _max_order_date(self, match):
        d = validated(self.db).find_one(match, {"_id": 0, "order_date": 1},
                                        sort=[("order_date", -1)])
        return d["order_date"] if d else None

    # ---------------- daily_sales_summary ----------------
    def refresh_daily_sales(self, incremental=True):
        wm = None if not incremental else self.get_watermark("daily_sales_summary")
        if not incremental:
            self.daily.delete_many({})
        match = {"order_date": {"$gt": wm}} if wm else {}
        changed = validated(self.db).count_documents(match)
        if wm and changed == 0:
            print("[mv] daily_sales_summary: لا بيانات جديدة — لا شيء يُعاد حسابه", flush=True)
            self.set_watermark("daily_sales_summary", wm,
                               {"mode": "incremental", "changed_docs": 0, "groups_updated": 0})
            return {"view": "daily_sales_summary", "mode": "incremental",
                    "changed_docs": 0, "groups_updated": 0}

        # 1) الأيام المتأثرة فقط (ليست كل الأيام)
        days = [d["_id"] for d in validated(self.db).aggregate(
            [{"$match": match},
             {"$group": {"_id": {"$substr": ["$order_date", 0, 10]}}}],
            allowDiskUse=True)]
        # 2) إعادة حساب هذه الأيام كاملة من المصدر (عدّ مميز بمرحلتين)
        rows = list(validated(self.db).aggregate([
            {"$addFields": {"day": {"$substr": ["$order_date", 0, 10]}}},
            {"$match": {"day": {"$in": days}}},
            {"$group": {"_id": {"day": "$day", "cid": "$customer_id"},
                        "sales": {"$sum": "$total_amount"}, "orders": {"$sum": 1}}},
            {"$group": {"_id": "$_id.day", "total_sales": {"$sum": "$sales"},
                        "order_count": {"$sum": "$orders"},
                        "unique_customers_count": {"$sum": 1}}},
        ], allowDiskUse=True))
        for r in rows:
            self.daily.update_one(
                {"date": r["_id"]},
                {"$set": {"date": r["_id"], "total_sales": r["total_sales"],
                          "order_count": r["order_count"],
                          "unique_customers_count": r["unique_customers_count"],
                          "avg_order_value": (r["total_sales"] / r["order_count"]
                                              if r["order_count"] else 0)}},
                upsert=True)
        new_wm = self._max_order_date(match) or wm
        mode = "incremental" if wm else "full"
        self.set_watermark("daily_sales_summary", new_wm,
                           {"mode": mode, "changed_docs": changed,
                            "groups_updated": len(rows)})
        print(f"[mv] daily_sales_summary: mode={mode} changed={changed} "
              f"days_updated={len(rows)}", flush=True)
        return {"view": "daily_sales_summary", "mode": mode,
                "changed_docs": changed, "groups_updated": len(rows)}

    # ---------------- top_products_summary ----------------
    def refresh_top_products(self, incremental=True):
        wm = None if not incremental else self.get_watermark("top_products_summary")
        if not incremental:
            self.products.delete_many({})
        match = {"order_date": {"$gt": wm}} if wm else {}
        changed = validated(self.db).count_documents(match)
        if wm and changed == 0:
            print("[mv] top_products_summary: لا بيانات جديدة", flush=True)
            self.set_watermark("top_products_summary", wm,
                               {"mode": "incremental", "changed_docs": 0, "groups_updated": 0})
            return {"view": "top_products_summary", "mode": "incremental",
                    "changed_docs": 0, "groups_updated": 0}

        # 1) الـ SKUs المتأثرة فقط
        skus = [s["_id"] for s in validated(self.db).aggregate(
            [{"$match": match}, {"$unwind": "$items"},
             {"$group": {"_id": "$items.sku"}}], allowDiskUse=True)]
        # 2) إعادة حساب هذه المنتجات كاملة من المصدر
        rows = list(validated(self.db).aggregate([
            {"$match": {"items.sku": {"$in": skus}}},
            {"$unwind": "$items"},
            {"$match": {"items.sku": {"$in": skus}}},
            {"$group": {"_id": {"sku": "$items.sku", "name": "$items.name"},
                        "total_quantity_sold": {"$sum": "$items.qty"},
                        "total_revenue": {"$sum": {"$multiply": ["$items.qty",
                                                                 "$items.unit_price"]}},
                        "orders_containing": {"$sum": 1}}},
        ], allowDiskUse=True))
        for r in rows:
            self.products.update_one(
                {"sku": r["_id"]["sku"]},
                {"$set": {"sku": r["_id"]["sku"], "product_name": r["_id"]["name"],
                          "total_quantity_sold": r["total_quantity_sold"],
                          "total_revenue": r["total_revenue"],
                          "orders_containing": r["orders_containing"]}},
                upsert=True)
        new_wm = self._max_order_date(match) or wm
        mode = "incremental" if wm else "full"
        self.set_watermark("top_products_summary", new_wm,
                           {"mode": mode, "changed_docs": changed,
                            "groups_updated": len(rows)})
        print(f"[mv] top_products_summary: mode={mode} changed={changed} "
              f"products_updated={len(rows)}", flush=True)
        return {"view": "top_products_summary", "mode": mode,
                "changed_docs": changed, "groups_updated": len(rows)}

    # ---------------- عام ----------------
    def refresh_all(self, incremental=True):
        return {"daily_sales_summary": self.refresh_daily_sales(incremental),
                "top_products_summary": self.refresh_top_products(incremental)}

    def get_status(self):
        return {v: make_jsonable(self.meta.find_one({"_id": v}, {"_id": 0}))
                for v in ("daily_sales_summary", "top_products_summary")}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--action", choices=["refresh", "full-rebuild", "status"],
                    default="refresh")
    ap.add_argument("--view", choices=["daily_sales", "top_products", "all"],
                    default="all")
    a = ap.parse_args()
    client, db = open_db()
    try:
        mv = MaterializedViewManager(db)
        if a.action == "status":
            print(json.dumps(mv.get_status(), ensure_ascii=False, indent=2), flush=True)
            return
        incremental = (a.action == "refresh")
        if a.view == "daily_sales":
            result = {"daily_sales_summary": mv.refresh_daily_sales(incremental)}
        elif a.view == "top_products":
            result = {"top_products_summary": mv.refresh_top_products(incremental)}
        else:
            result = mv.refresh_all(incremental)
        print(json.dumps(make_jsonable(result), ensure_ascii=False, indent=2), flush=True)
        print("[mv] الحالة النهائية:", flush=True)
        print(json.dumps(mv.get_status(), ensure_ascii=False, indent=2), flush=True)
    finally:
        client.close()


if __name__ == "__main__":
    main()