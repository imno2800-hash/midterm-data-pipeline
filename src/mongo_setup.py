"""اتصال، فهارس، Validators، Watermark، وكتابة Upsert آمنة."""
from __future__ import annotations
import time
from pymongo import MongoClient, UpdateOne
from config import settings

def _now(): return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())

def get_mongo_client(): return MongoClient(settings.MONGODB_URI)
def get_database(client): return client[settings.MONGODB_DATABASE]

def ensure_schema(db):
    names = db.list_collection_names()
    validator = {"$jsonSchema": {"bsonType": "object",
                                 "required": ["order_id", "quality_status"],
                                 "properties": {"quality_status": {"enum": ["valid", "corrected"]}}}}
    if settings.VALIDATED_COLLECTION not in names:
        db.create_collection(settings.VALIDATED_COLLECTION, validator=validator)
    else:
        try: db.command("collMod", settings.VALIDATED_COLLECTION, validator=validator)
        except Exception: pass
    db[settings.VALIDATED_COLLECTION].create_index("order_id", unique=True)
    db[settings.QUARANTINE_COLLECTION].create_index("run_id")
    db[settings.RAW_COLLECTION].create_index("run_id")  # فهرس عادي فقط: لا Validator ولا Unique على raw

def classify_upsert(existing, records):
    """existing: order_id -> وثيقة حالية. يرجع (inserts, updates, unchanged) بوعي النسخة."""
    inserts, updates, unchanged = [], [], 0
    for rec in records:
        oid = rec.get("order_id")
        if not oid: continue
        ex = existing.get(oid)
        if ex is None:
            inserts.append(rec); continue
        iv, ev = rec.get("version"), ex.get("version")
        if iv is not None and ev is not None:
            try: newer = int(iv) > int(ev)
            except (TypeError, ValueError): newer = str(rec.get("updated_at", "")) > str(ex.get("updated_at", ""))
        else:
            newer = str(rec.get("updated_at", "")) > str(ex.get("updated_at", ""))
        if newer: updates.append(rec)
        else: unchanged += 1
    return inserts, updates, unchanged

def bulk_upsert_validated(collection, records):
    if not records: return 0, 0, 0
    ids = list({r["order_id"] for r in records if r.get("order_id")})
    existing = {d["order_id"]: d for d in collection.find(
        {"order_id": {"$in": ids}}, {"order_id": 1, "version": 1, "updated_at": 1})}
    inserts, updates, unchanged = classify_upsert(existing, records)
    if inserts: collection.insert_many(inserts, ordered=False)
    if updates: collection.bulk_write(
        [UpdateOne({"order_id": r["order_id"]}, {"$set": r}, upsert=False) for r in updates],
        ordered=False)
    return len(inserts), len(updates), unchanged

def save_quarantine_batch(collection, items, run_id, source_file):
    if not items: return 0
    docs = [{"run_id": run_id, "source_file": source_file, "ingested_at": _now(),
             "error_codes": it["error_codes"], "error_details": it["error_details"],
             "record_raw": it["raw"]} for it in items]
    collection.insert_many(docs, ordered=False)
    return len(docs)

def get_watermark(db):
    d = db[settings.METADATA_COLLECTION].find_one({"_id": "watermark"})
    return d["value"] if d else None

def save_watermark(db, value, run_id):
    db[settings.METADATA_COLLECTION].update_one(
        {"_id": "watermark"},
        {"$set": {"value": value, "last_run_id": run_id, "updated_at": _now()}},
        upsert=True)

def save_pipeline_metadata(db, result):
    db[settings.METADATA_COLLECTION].insert_one({"type": "run", "saved_at": _now(), **result})