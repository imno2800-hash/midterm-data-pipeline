"""مرحلة الجودة والتصنيف للمحركين — نفس القواعد تماماً (quality_rules) لكليهما."""
from __future__ import annotations
import json
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, StringType, StructField, StructType
from config import settings
from src.mongo_setup import bulk_upsert_validated, save_quarantine_batch
from src.quality_rules import validate_records

def _parse_raw(doc):
    rr = doc.get("raw_record")
    if isinstance(rr, str):
        try: return json.loads(rr)
        except Exception: return {}
    return dict(rr) if isinstance(rr, dict) else {}

def _finalize_valid(res, run_id):
    doc = dict(res["normalized_record"])
    doc.setdefault("version", 1)
    doc.setdefault("updated_at", doc.get("order_date"))
    doc["quality_status"] = res["quality_status"]
    doc["corrections"] = res["corrections"]          # Audit Trail (6.7)
    doc["last_run_id"] = run_id
    return doc

def _apply_records(records, run_id, source_file, db, metrics):
    results = validate_records(records)
    valid_docs, quar_items = [], []
    for rec, res in zip(records, results):
        if res["quality_status"] == "quarantined":
            quar_items.append({"error_codes": res["error_codes"],
                               "error_details": res["error_details"], "raw": rec})
            metrics.add_errors(res["error_codes"])
            metrics.quarantine_count += 1
        else:
            valid_docs.append(_finalize_valid(res, run_id))
            metrics.corrected_count += 1 if res["quality_status"] == "corrected" else 0
            metrics.valid_count += 1 if res["quality_status"] == "valid" else 0
    ins, upd, unch = bulk_upsert_validated(db[settings.VALIDATED_COLLECTION], valid_docs)
    metrics.record_insert(ins); metrics.record_update(upd); metrics.record_unchanged(unch)
    save_quarantine_batch(db[settings.QUARANTINE_COLLECTION], quar_items, run_id, source_file)

def run_quality_python(db, run_id, metrics, source_file, limit=None):
    """للملفات الصغيرة و Delta: يقرأ raw الخاص بنفس run_id فقط."""
    cursor = db[settings.RAW_COLLECTION].find({"run_id": run_id}, {"_id": 0})
    batch, processed, batch_no, max_wm = [], 0, 0, None
    for doc in cursor:
        rec = _parse_raw(doc)
        ua = str(rec.get("updated_at") or "")
        if ua and (max_wm is None or ua > max_wm): max_wm = ua
        batch.append(rec); processed += 1
        if len(batch) >= settings.BATCH_SIZE:
            batch_no += 1
            _apply_records(batch, run_id, source_file, db, metrics)
            print(f"[quality] batch #{batch_no} processed={processed}", flush=True)
            batch = []
        if limit and processed >= limit: break
    if batch: _apply_records(batch, run_id, source_file, db, metrics)
    metrics.rows_read = processed
    return {"max_updated_at": max_wm}

# ---------------- مسار Spark الموازي ----------------
Q_SCHEMA = StructType([StructField("status", StringType(), True),
                       StructField("record_json", StringType(), True),
                       StructField("corrections_json", StringType(), True),
                       StructField("error_codes", ArrayType(StringType()), True),
                       StructField("error_details", ArrayType(StringType()), True)])

def _validate_udf():
    return F.udf(lambda raw_json: _validate_row(raw_json), Q_SCHEMA)

def _validate_row(raw_json):
    rec = json.loads(raw_json) if raw_json else {}
    res = validate_records([rec])[0]
    return (res["quality_status"],
            json.dumps(res["normalized_record"], ensure_ascii=False, default=str),
            json.dumps(res["corrections"], ensure_ascii=False, default=str),
            res["error_codes"], res["error_details"])

def _make_upsert_partition(acc_ins, acc_upd, acc_unch):
    def _upsert_partition(rows):
        from pymongo import MongoClient
        from config import settings as st
        from src.mongo_setup import bulk_upsert_validated
        client = MongoClient(st.MONGODB_URI)
        coll = client[st.MONGODB_DATABASE][st.VALIDATED_COLLECTION]
        batch = []
        def flush():
            if not batch: return
            i, u, n = bulk_upsert_validated(coll, batch[:])
            acc_ins.add(i); acc_upd.add(u); acc_unch.add(n)
            batch.clear()
        for row in rows:
            rec = json.loads(row.record_json)
            rec.setdefault("version", 1)
            rec.setdefault("updated_at", rec.get("order_date"))
            rec["quality_status"] = row.status
            rec["corrections"] = json.loads(row.corrections_json)
            batch.append(rec)
            if len(batch) >= 1000: flush()
        flush()
        client.close()
    return _upsert_partition

def run_quality_spark(spark, db, run_id, metrics, source_file):
    """معالجة موازية كاملة على نفس قواعد بايثون (تجنب حالة خصم القسم 13)."""
    raw_df = (spark.read.format("mongodb")
              .option("spark.mongodb.connection.uri", settings.MONGODB_URI)
              .option("spark.mongodb.database", settings.MONGODB_DATABASE)
              .option("spark.mongodb.collection", settings.RAW_COLLECTION)
              .option("spark.mongodb.read.aggregation.pipeline",
                      json.dumps([{"$match": {"run_id": run_id}}]))
              .load())
    max_wm = raw_df.select(
        F.max(F.get_json_object("raw_record", "$.updated_at")).alias("m")).collect()[0]["m"]
    q = raw_df.withColumn("q", _validate_udf()(F.col("raw_record")))

    for r in q.select(F.col("q.status").alias("st")).groupBy("st").count().collect():
        if r.st == "valid": metrics.valid_count = r["count"]
        elif r.st == "corrected": metrics.corrected_count = r["count"]
        else: metrics.quarantine_count = r["count"]
    metrics.rows_read = (metrics.valid_count + metrics.corrected_count
                         + metrics.quarantine_count)
    metrics.error_case_counts = {r.code: r["count"] for r in q.select(
        F.explode(F.col("q.error_codes")).alias("code")).groupBy("code").count().collect()}

    (q.filter(F.col("q.status") == "quarantined")
      .select(F.lit(run_id).alias("run_id"), F.lit(source_file).alias("source_file"),
              F.current_timestamp().cast("string").alias("ingested_at"),
              F.col("q.error_codes").alias("error_codes"),
              F.col("q.error_details").alias("error_details"),
              F.col("raw_record").alias("record_raw"))
      .write.format("mongodb").mode("append")
      .option("spark.mongodb.connection.uri", settings.MONGODB_URI)
      .option("spark.mongodb.database", settings.MONGODB_DATABASE)
      .option("spark.mongodb.collection", settings.QUARANTINE_COLLECTION)
      .save())

    acc_i, acc_u, acc_n = (spark.sparkContext.accumulator(0) for _ in range(3))
    (q.filter(F.col("q.status") != "quarantined")
      .select(F.col("q.status").alias("status"),
              F.col("q.record_json").alias("record_json"),
              F.col("q.corrections_json").alias("corrections_json"))
      .foreachPartition(_make_upsert_partition(acc_i, acc_u, acc_n)))
    metrics.record_insert(acc_i.value); metrics.record_update(acc_u.value)
    metrics.record_unchanged(acc_n.value)
    return {"max_updated_at": max_wm}