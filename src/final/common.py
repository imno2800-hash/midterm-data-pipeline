"""أدوات مشتركة لمتطلبات المشروع النهائي — بدون أي قيم مثبتة."""
from __future__ import annotations
from datetime import datetime, timedelta
from bson import ObjectId
from config import settings
from src.mongo_setup import get_database, get_mongo_client


def open_db():
    client = get_mongo_client()
    return client, get_database(client)


def validated(db):
    return db[settings.VALIDATED_COLLECTION]


def make_jsonable(obj):
    """تحويل أي نتيجة MongoDB إلى JSON آمن."""
    if isinstance(obj, dict):
        return {str(k): make_jsonable(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [make_jsonable(v) for v in obj]
    if isinstance(obj, ObjectId):
        return str(obj)
    if isinstance(obj, datetime):
        return obj.isoformat()
    if isinstance(obj, bytes):
        return obj.decode("utf-8", "ignore")
    return obj


def resolve_params(db):
    """يستخرج قيم الباراميترات من البيانات نفسها وقت التشغيل."""
    v = validated(db)
    sample = v.find_one({"city": {"$type": "string"}},
                        {"_id": 0, "city": 1, "status": 1, "customer_id": 1})
    first = v.find_one({}, {"_id": 0, "order_date": 1}, sort=[("order_date", 1)])
    agg = list(v.aggregate([{"$group": {"_id": None, "avg_total": {"$avg": "$total_amount"}}}]))
    avg_total = (agg[0]["avg_total"] if agg and agg[0].get("_id") is not None else 0.0) or 0.0
    base = (first or {}).get("order_date") or "1970-01-01T00:00:00"
    try:
        date_to = (datetime.fromisoformat(base) + timedelta(days=30)).isoformat()
    except ValueError:
        date_to = base
    return {
        "city": (sample or {}).get("city"),
        "status": (sample or {}).get("status"),
        "customer_id": (sample or {}).get("customer_id"),
        "date_from": base,
        "date_to": date_to,
        "amount_threshold": round(avg_total * 1.5, 2),
    }