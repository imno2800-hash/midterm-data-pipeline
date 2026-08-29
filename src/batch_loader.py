"""تحميل Streaming للدفعات الصغيرة إلى orders_raw (بند 6.3)."""
from __future__ import annotations
import csv, json, time
from config import settings

def _now(): return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())

def _flush(collection, rows, run_id, source_file, start_row):
    docs = [{"run_id": run_id, "source_file": source_file,
             "source_row_number": start_row + i + 1, "ingested_at": _now(),
             "engine_used": "python_batch",
             "raw_record": json.dumps(row, ensure_ascii=False)}
            for i, row in enumerate(rows)]
    try:
        collection.insert_many(docs, ordered=False)
    except Exception as exc:
        print(f"[batch] ERROR عند الصف {start_row}: {exc}", flush=True)
        raise
    return len(docs)

def load_csv_batch(collection, path, run_id, batch_size=None):
    batch_size = batch_size or settings.BATCH_SIZE
    t0, total, batch_no = time.perf_counter(), 0, 0
    with open(path, encoding="utf-8-sig", newline="") as f:
        batch = []
        for row in csv.DictReader(f):
            batch.append(row)
            if len(batch) >= batch_size:
                total += _flush(collection, batch, run_id, str(path), total)
                batch_no += 1
                el = time.perf_counter() - t0
                print(f"[batch] #{batch_no} records={total} elapsed={el:.1f}s "
                      f"rate={total / el:.0f}/s", flush=True)
                batch = []
        if batch:
            total += _flush(collection, batch, run_id, str(path), total)
    elapsed = round(time.perf_counter() - t0, 3)
    return {"records_loaded": total, "batch_size": batch_size,
            "seconds_elapsed": elapsed,
            "throughput_records_per_sec": round(total / elapsed, 2) if elapsed else 0}