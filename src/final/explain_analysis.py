"""explain("executionStats") لثلاثة استعلامات قبل وبعد الفهارس + سبب كل فهرس."""
from __future__ import annotations
import json, time
from pathlib import Path
from config import settings
from src.final.common import make_jsonable, open_db, resolve_params
from src.final.indexes import INDEXES, create_all_indexes, drop_secondary_indexes
from src.final.queries import QUERIES, build_query

EXPLAIN_QUERIES = ["orders_by_city", "orders_in_date_range", "city_status_orders"]


def _leaf_stage(stage):
    while stage:
        if "inputStage" in stage:
            stage = stage["inputStage"]
        else:
            return stage.get("stage")
    return None


def run_explain(db, name, params):
    flt, opts, _ = build_query(db, name, params)
    cmd = {"find": settings.VALIDATED_COLLECTION, "filter": flt}
    if opts.get("sort"):
        cmd["sort"] = dict(opts["sort"])
    if opts.get("limit"):
        cmd["limit"] = opts["limit"]
    t0 = time.perf_counter()
    ex = db.command("explain", cmd, verbosity="executionStats")
    wall = round(time.perf_counter() - t0, 3)
    st = ex.get("executionStats", {})
    return {"plan_stage": _leaf_stage(st.get("executionStages", {})),
            "executionTimeMillis": st.get("executionTimeMillis"),
            "totalDocsExamined": st.get("totalDocsExamined"),
            "totalKeysExamined": st.get("totalKeysExamined"),
            "nReturned": st.get("nReturned"),
            "wall_seconds": wall}


def main():
    client, db = open_db()
    try:
        params = resolve_params(db)
        print("[explain] المرحلة 1: بدون فهارس ثانوية ...", flush=True)
        drop_secondary_indexes(db)
        before = {n: run_explain(db, n, params) for n in EXPLAIN_QUERIES}

        print("[explain] المرحلة 2: إنشاء الفهارس (قد يستغرق دقائق على 27M) ...", flush=True)
        create_all_indexes(db)
        after = {n: run_explain(db, n, params) for n in EXPLAIN_QUERIES}

        report = {"generated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                  "params": make_jsonable(params), "queries": {}}
        for n in EXPLAIN_QUERIES:
            idx_name = QUERIES[n]["index"]
            report["queries"][n] = {
                "description": QUERIES[n]["description"],
                "index": {"name": idx_name, "keys": INDEXES[idx_name]["keys"],
                          "reason": INDEXES[idx_name]["reason"]},
                "before_indexes": before[n],
                "after_indexes": after[n],
            }
            b, a = before[n], after[n]
            print(f"[explain] {n}:\n"
                  f"   before: stage={b['plan_stage']} docsExamined={b['totalDocsExamined']} "
                  f"time={b['executionTimeMillis']}ms\n"
                  f"   after : stage={a['plan_stage']} docsExamined={a['totalDocsExamined']} "
                  f"keysExamined={a['totalKeysExamined']} time={a['executionTimeMillis']}ms",
                  flush=True)

        out = Path("reports") / "final"
        out.mkdir(parents=True, exist_ok=True)
        (out / "explain_results.json").write_text(
            json.dumps(make_jsonable(report), ensure_ascii=False, indent=2),
            encoding="utf-8")
        print("[explain] saved -> reports/final/explain_results.json", flush=True)
    finally:
        client.close()


if __name__ == "__main__":
    main()