"""المهام المجدولة مع تسجيل كامل — بند 4 النهائي.

مهمتان:
1. refresh_materialized_views : تحديث تزايدي للعروض المادية (كل 5 دقائق).
2. generate_periodic_report   : تقرير دوري يحفظ JSON في
   reports/final/periodic_reports (كل 10 دقائق).

كل تنفيذ يُسجَّل في مجموعة job_logs:
job_name, trigger, status, start_time, end_time, duration_seconds, result/error.
"""
from __future__ import annotations
import argparse
import json
import time
import traceback
from datetime import datetime, timezone
from pathlib import Path

from src.final.aggregations import run_all_aggregations
from src.final.common import make_jsonable, open_db
from src.final.materialized_views import MaterializedViewManager


def _now():
    return datetime.now(timezone.utc)


def _summarize(obj):
    """تلخيص النتيجة لسجل المهمة (بدون إغراق MongoDB)."""
    if isinstance(obj, dict):
        return {k: _summarize(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return obj[:3]
    return obj


# ---------------- المهمتان ----------------
def job_refresh_materialized_views(db):
    """تحديث تزايدي لكلا العرضين الماديين."""
    return MaterializedViewManager(db).refresh_all(incremental=True)


def job_generate_periodic_report(db):
    """تقرير دوري كامل يحفظ ملف JSON مستقل."""
    results = run_all_aggregations(db)
    out_dir = Path("reports") / "final" / "periodic_reports"
    out_dir.mkdir(parents=True, exist_ok=True)
    fname = out_dir / f"report_{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}.json"
    fname.write_text(json.dumps({"generated_at": _now().isoformat(),
                                 "reports": make_jsonable(results)},
                                ensure_ascii=False, indent=2), encoding="utf-8")
    return {"report_file": str(fname),
            "report_counts": {n: r.get("count") for n, r in results.items()
                              if isinstance(r, dict) and "count" in r}}


JOBS = {
    "refresh_materialized_views": {
        "description": "تحديث تزايدي للعروض المادية",
        "interval_seconds": 300,
        "first_delay_seconds": 5,
        "func": job_refresh_materialized_views,
    },
    "generate_periodic_report": {
        "description": "تقرير دوري (5 تقارير) يحفظ في periodic_reports",
        "interval_seconds": 600,
        "first_delay_seconds": 30,
        "func": job_generate_periodic_report,
    },
}


# ---------------- التنفيذ مع التسجيل ----------------
def run_job(db, name, trigger="manual"):
    if name not in JOBS:
        raise KeyError(f"مهمة غير معروفة: {name} — المتاح: {list(JOBS)}")
    start = _now()
    status, result, error = "SUCCESS", None, None
    try:
        result = JOBS[name]["func"](db)
    except Exception as e:
        status, error = "FAILED", f"{e}\n{traceback.format_exc()}"
    end = _now()
    entry = {"job_name": name, "trigger": trigger, "status": status,
             "start_time": start.isoformat(), "end_time": end.isoformat(),
             "duration_seconds": round((end - start).total_seconds(), 3),
             "result": make_jsonable(_summarize(result)) if isinstance(result, dict) else make_jsonable(result),
             "error": error}
    db["job_logs"].insert_one(entry)
    print(f"[job] {name}: {status} in {entry['duration_seconds']}s "
          f"({trigger})", flush=True)
    return entry


# ---------------- المجدول ----------------
class Scheduler:
    def __init__(self, db):
        self.db = db
        now = time.monotonic()
        self.next_run = {n: now + s["first_delay_seconds"] for n, s in JOBS.items()}

    def loop(self, stop_after=None):
        t0 = time.monotonic()
        while True:
            now = time.monotonic()
            for name, spec in JOBS.items():
                if now >= self.next_run[name]:
                    try:
                        run_job(self.db, name, trigger="scheduled")
                    except Exception as e:
                        print(f"[scheduler] خطأ في {name}: {e}", flush=True)
                    self.next_run[name] = now + spec["interval_seconds"]
            if stop_after and (now - t0) >= stop_after:
                break
            time.sleep(2)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--run", default=None, help="تشغيل يدوي لمهمة بالاسم")
    ap.add_argument("--daemon", action="store_true", help="تشغيل المجدول")
    ap.add_argument("--stop-after", type=int, default=None,
                    help="إيقاف المجدول بعد N ثانية (للعرض)")
    ap.add_argument("--logs", type=int, default=0, help="عرض آخر N سجل تنفيذ")
    a = ap.parse_args()
    client, db = open_db()
    try:
        if a.logs:
            for e in db["job_logs"].find().sort("_id", -1).limit(a.logs):
                e.pop("_id", None)
                print(json.dumps(make_jsonable(e), ensure_ascii=False, indent=2),
                      flush=True)
            return
        if a.run:
            entry = run_job(db, a.run, trigger="manual")
            print(json.dumps(make_jsonable(entry), ensure_ascii=False, indent=2),
                  flush=True)
            return
        if a.daemon:
            print("[scheduler] المجدول يعمل: refresh كل 300ث، report كل 600ث "
                  "(Ctrl+C للإيقاف)", flush=True)
            try:
                Scheduler(db).loop(stop_after=a.stop_after)
            except KeyboardInterrupt:
                pass
            print("[scheduler] توقف المجدول", flush=True)
    finally:
        client.close()


if __name__ == "__main__":
    main()