"""نقطة التشغيل الوحيدة: run / verify — Orchestrator رفيع بلا منطق معالجة."""
from __future__ import annotations
import argparse
from pathlib import Path
from config import settings
from src import batch_loader, elt_pipeline, file_router, metrics as mmod
from src.mongo_setup import (ensure_schema, get_database, get_mongo_client,
                             get_watermark, save_pipeline_metadata, save_watermark)
from src.spark_loader import create_spark_session, load_large_csv_to_raw

def _print_summary(r):
    print("\n" + "=" * 70, flush=True)
    for k in ("run_id", "engine_used", "file_name", "file_size_mb", "rows_read",
              "valid_count", "corrected_count", "quarantine_count",
              "inserted_count", "updated_count", "unchanged_count",
              "batch_size", "partitions", "elapsed_seconds", "throughput",
              "watermark", "status"):
        print(f"{k:<18}: {r.get(k)}", flush=True)
    print(f"{'error_case_counts':<18}: {r.get('error_case_counts')}", flush=True)
    print("=" * 70, flush=True)

def run_pipeline(input_file, engine_override=None, delta_mode=False, limit=None):
    run_id = mmod.new_run_id("delta" if delta_mode else "run")
    route = file_router.inspect(input_file, run_id)
    if engine_override: route.engine = engine_override
    file_router.print_route(route)
    metrics = mmod.PipelineMetrics(
        run_id, route.engine, file_name=route.name, file_size_mb=route.size_mb,
        batch_size=settings.BATCH_SIZE if route.engine == "python_batch" else None)
    client = get_mongo_client(); spark = None
    try:
        client.admin.command("ping")
        db = get_database(client)
        ensure_schema(db)
        old_wm = get_watermark(db)
        print("[main] RAW INGESTION ...", flush=True)
        if route.engine == "python_batch":
            load = batch_loader.load_csv_batch(db[settings.RAW_COLLECTION], route.path, run_id)
        else:
            spark = create_spark_session()
            load = load_large_csv_to_raw(spark, route.path, run_id)
            metrics.partitions = load["partitions"]
        metrics.raw_loaded = load["records_loaded"]
        print("[main] QUALITY + CLASSIFICATION ...", flush=True)
        if route.engine == "pyspark":
            qr = elt_pipeline.run_quality_spark(spark, db, run_id, metrics, route.name)
        else:
            qr = elt_pipeline.run_quality_python(db, run_id, metrics, route.name, limit=limit)
        new_wm = qr.get("max_updated_at")
        if new_wm and (old_wm is None or new_wm > old_wm):
            save_watermark(db, new_wm, run_id); metrics.watermark = new_wm
        else:
            metrics.watermark = old_wm
        metrics.finish("SUCCESS")
        result = metrics.to_dict()
        mmod.save_results(metrics)
        save_pipeline_metadata(db, result)
        mmod.assert_consistency(result)
        _print_summary(result)
        return result
    except Exception:
        metrics.finish("FAILED")
        mmod.save_results(metrics)
        raise
    finally:
        if spark is not None: spark.stop()
        client.close()

def run_quality_from_raw(run_id, file_name="orders_huge_mixed_quality.csv"):
    """تشغيل الجودة على raw موجود (بند 6.5: orders_raw طبقة تتبع تاريخية)."""
    from src import elt_pipeline
    from src.mongo_setup import ensure_schema, get_database, get_mongo_client, \
                                 get_watermark, save_pipeline_metadata, save_watermark
    metrics = mmod.PipelineMetrics(run_id, "pyspark_quality_python",
                                   file_name=file_name, batch_size=settings.BATCH_SIZE)
    client = get_mongo_client(); db = get_database(client)
    ensure_schema(db)
    old_wm = get_watermark(db)
    # عدد سجلات هذا الـ run_id
    raw_count = db[settings.RAW_COLLECTION].count_documents({"run_id": run_id})
    if raw_count == 0:
        raise RuntimeError(f"لا توجد سجلات بـ run_id={run_id} في orders_raw")
    metrics.raw_loaded = raw_count
    print(f"[main] QUALITY on existing raw: run_id={run_id}, count={raw_count}", flush=True)
    try:
        qr = elt_pipeline.run_quality_python(db, run_id, metrics, file_name)
        new_wm = qr.get("max_updated_at")
        if new_wm and (old_wm is None or new_wm > old_wm):
            save_watermark(db, new_wm, run_id); metrics.watermark = new_wm
        else:
            metrics.watermark = old_wm
        metrics.rows_read = raw_count
        metrics.finish("SUCCESS")
        result = metrics.to_dict()
        mmod.save_results(metrics)
        save_pipeline_metadata(db, result)
        mmod.assert_consistency(result)
        _print_summary(result)
        return result
    except Exception:
        metrics.finish("FAILED"); mmod.save_results(metrics); raise
    finally:
        client.close()
        
def verify():
    """فحص Idempotency: لا Duplicate business records (بند 6.10/14)."""
    client = get_mongo_client(); db = get_database(client)
    valc = db[settings.VALIDATED_COLLECTION]
    total = valc.count_documents({})
    dups = list(valc.aggregate([{"$group": {"_id": "$order_id", "n": {"$sum": 1}}},
                                {"$match": {"n": {"$gt": 1}}}, {"$limit": 5}]))
    print(f"[verify] validated={total} duplicate_business_keys={len(dups)}", flush=True)
    assert not dups, "Duplicate business records موجودة!"
    client.close()

def main():
    ap = argparse.ArgumentParser("midterm-data-pipeline")
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("run")
    p.add_argument("--input", type=Path, default=settings.INPUT_FILE_PATH)
    p.add_argument("--engine", choices=["python_batch", "pyspark"], default=None)
    p.add_argument("--delta", action="store_true",
                   help="تعامل كملف Delta (مسار B): تحديث watermark بعد التشغيل")
    p.add_argument("--limit", type=int, default=None, help="للتصحيح فقط")
    sub.add_parser("verify")
    args = ap.parse_args()
    if args.cmd == "run":
        run_pipeline(args.input, args.engine, args.delta, args.limit)
    else:
        verify()

if __name__ == "__main__":
    main()