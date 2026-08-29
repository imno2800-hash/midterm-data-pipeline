"""يبني checkpoint من الحالة الحالية لقاعدة البيانات (بعد تشغيل مات منتصف الطريق)."""
import json
from pathlib import Path
from pymongo import MongoClient

RUN_ID = "run_20260827T223135Z"
d = MongoClient()["midterm_data_pipeline"]

val = {x["_id"]: x["n"] for x in d.orders_validated.aggregate(
    [{"$group": {"_id": "$quality_status", "n": {"$sum": 1}}}])}
valid, corrected = val.get("valid", 0), val.get("corrected", 0)
quar = d.orders_quarantine.count_documents({})
errors = {x["_id"]: x["n"] for x in d.orders_quarantine.aggregate(
    [{"$unwind": "$error_codes"}, {"$group": {"_id": "$error_codes", "n": {"$sum": 1}}}])}

ckpt = {"processed": valid + corrected + quar, "valid": valid, "corrected": corrected,
        "quarantine": quar, "inserted": valid + corrected, "updated": 0,
        "unchanged": 0, "errors": errors}
Path(f"reports/checkpoint_{RUN_ID}.json").write_text(
    json.dumps(ckpt, ensure_ascii=False), encoding="utf-8")
print("checkpoint جاهز:", ckpt["processed"], "سجل سيتم تخطيها")