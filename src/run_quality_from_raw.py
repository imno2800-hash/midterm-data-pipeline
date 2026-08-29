"""تشغيل جودة قابل للاستئناف: تخطي ما عولج (ترتيب طبيعي ثابت) ثم إكمال."""
import argparse, json, time
from pathlib import Path
from config import settings
from src import elt_pipeline, metrics as mmod
from src.mongo_setup import (ensure_schema, get_database, get_mongo_client,
                             get_watermark, save_pipeline_metadata, save_watermark)

def _print_summary(r):
    print("\n" + "=" * 70, flush=True)
    for k in ("run_id", "engine_used", "rows_read", "valid_count", "corrected_count",
              "quarantine_count", "inserted_count", "updated_count", "unchanged_count",
              "elapsed_seconds", "throughput", "watermark", "status"):
        print(f"{k:<18}: {r.get(k)}", flush=True)
    print(f"{'error_case_counts':<18}: {r.get('error_case_counts')}", flush=True)
    print("=" * 70, flush=True)

def _save_ckpt(path, processed, m):
    path.write_text(json.dumps({"processed": processed, "valid": m.valid_count,
        "corrected": m.corrected_count, "quarantine": m.quarantine_count,
        "inserted": m.inserted_count, "updated": m.updated_count,
        "unchanged": m.unchanged_count, "errors": m.error_case_counts},
        ensure_ascii=False), encoding="utf-8")

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--run-id", required=True)
    ap.add_argument("--resume", action="store_true")
    ap.add_argument("--file-name", default="orders_huge_mixed_quality.csv")
    args = ap.parse_args()
    run_id = args.run_id
    ckpt = Path("reports") / f"checkpoint_{run_id}.json"

    client = get_mongo_client(); db = get_database(client); ensure_schema(db)
    session = client.start_session()      # جلسة صريحة تمنع timeout بعد 30 دقيقة
    metrics = mmod.PipelineMetrics(run_id, "python_batch_quality",
                                   file_name=args.file_name, batch_size=settings.BATCH_SIZE)
    skip = 0
    if args.resume and ckpt.exists():
        ck = json.loads(ckpt.read_text(encoding="utf-8"))
        skip = ck["processed"]
        metrics.valid_count, metrics.corrected_count = ck["valid"], ck["corrected"]
        metrics.quarantine_count = ck["quarantine"]
        metrics.inserted_count, metrics.updated_count = ck["inserted"], ck["updated"]
        metrics.unchanged_count, metrics.error_case_counts = ck["unchanged"], ck["errors"]
        print(f"[resume] سيتم تخطي {skip} سجل سبق معالجتها", flush=True)

    rawc = db[settings.RAW_COLLECTION]
    total = rawc.count_documents({"run_id": run_id})
    # بدون sort: نفس الترتيب الطبيعي الذي قرأ به التشغيل الأصلي (ثابت لأن raw لا يُكتب الآن)
    cursor = rawc.find({"run_id": run_id}, {"raw_record": 1},
                   skip=skip, no_cursor_timeout=True, session=session)

    batch, batch_no, processed, t0 = [], 0, skip, time.perf_counter()
    try:
        for doc in cursor:
            batch.append(elt_pipeline._parse_raw(doc))
            if len(batch) >= settings.BATCH_SIZE:
                elt_pipeline._apply_records(batch, run_id, args.file_name, db, metrics)
                processed += len(batch); batch_no += 1
                _save_ckpt(ckpt, processed, metrics)
                el = time.perf_counter() - t0
                done = processed - skip
                eta = (total - processed) / (done / el) / 60 if done else 0
                print(f"[quality] batch #{batch_no} processed={processed}/{total} "
                      f"rate={done / el:.0f}/s eta={eta:.0f}min", flush=True)
                batch = []
        if batch:
            elt_pipeline._apply_records(batch, run_id, args.file_name, db, metrics)
            processed += len(batch); _save_ckpt(ckpt, processed, metrics)

        wm = list(db[settings.VALIDATED_COLLECTION].aggregate(
            [{"$group": {"_id": None, "m": {"$max": "$updated_at"}}}]))
        new_wm = wm[0]["m"] if wm else None
        old_wm = get_watermark(db)
        if new_wm and (old_wm is None or new_wm > old_wm):
            save_watermark(db, new_wm, run_id); metrics.watermark = new_wm
        else:
            metrics.watermark = old_wm

        metrics.rows_read = processed
        metrics.finish("SUCCESS")
        result = metrics.to_dict()
        mmod.save_results(metrics); save_pipeline_metadata(db, result)
        mmod.assert_consistency(result)
        ckpt.unlink(missing_ok=True)
        _print_summary(result)
    except Exception as e:
        _save_ckpt(ckpt, processed, metrics)
        metrics.finish("FAILED"); mmod.save_results(metrics)
        print(f"[ERROR] {e} — أعد مع --resume للمتابعة من {processed}", flush=True)
        raise
    finally:
        try: cursor.close()
        except Exception: pass
        try: session.end_session()
        except Exception: pass
        client.close()

if __name__ == "__main__":
    main()  