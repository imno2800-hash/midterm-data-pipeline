"""واجهة FastAPI الموحدة — بند 5 من متطلبات المشروع النهائي.

تغطي جميع نقاط الـ API المطلوبة في الوثيقة:
- GET  /health
- POST /ingest
- POST /indexes
- GET  /queries
- GET  /queries/{name}
- GET  /aggregations
- GET  /aggregations/{name}
- POST /refresh-mv
- GET  /jobs
- POST /jobs/{name}/run

تشغيل:
    uvicorn src.api.main:app --reload --port 8000
"""
from __future__ import annotations
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

from fastapi import FastAPI, HTTPException, BackgroundTasks
from fastapi.responses import JSONResponse
from pydantic import BaseModel

from src.final.aggregations import AGGREGATIONS
from src.final.common import make_jsonable, open_db
from src.final.indexes import INDEXES, create_all_indexes
from src.final.materialized_views import MaterializedViewManager
from src.final.queries import QUERIES, execute_query
from src.final.scheduled_jobs import JOBS, run_job


# ---------------- FastAPI App ----------------
app = FastAPI(
    title="Data Pipeline API",
    description="واجهة موحدة لتشغيل جميع وظائف مشروع ELT",
    version="1.0.0",
)


# ---------------- Pydantic Models ----------------
class IngestRequest(BaseModel):
    file_path: str
    engine: Optional[str] = None
    delta: bool = False
    limit: Optional[int] = None


class RefreshMVRequest(BaseModel):
    incremental: bool = True
    view: Optional[str] = None


# ---------------- Health ----------------
@app.get("/health")
def health():
    """فحص صحة النظام واتصال MongoDB."""
    try:
        client, db = open_db()
        client.admin.command("ping")
        counts = {
            "orders_raw": db["orders_raw"].estimated_document_count(),
            "orders_validated": db["orders_validated"].estimated_document_count(),
            "orders_quarantine": db["orders_quarantine"].estimated_document_count(),
        }
        client.close()
        return {"status": "ok", "timestamp": datetime.now(timezone.utc).isoformat(),
                "collections": counts}
    except Exception as e:
        raise HTTPException(status_code=503, detail=f"MongoDB غير متاح: {e}")


# ---------------- Ingest (يستخدم نفس الـ Pipeline) ----------------
@app.post("/ingest")
def ingest(request: IngestRequest, background_tasks: BackgroundTasks):
    """تشغيل نفس الـ Pipeline الموجود في النصفي (بند 5: لا إعادة بناء)."""
    from src.main import run_pipeline

    path = Path(request.file_path)
    if not path.exists():
        raise HTTPException(status_code=404, detail=f"الملف غير موجود: {path}")

    # تشغيل Pipeline (تزامني — للعرض المباشر)
    try:
        result = run_pipeline(path,
                              engine_override=request.engine,
                              delta_mode=request.delta,
                              limit=request.limit)
        return make_jsonable(result)
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


# ---------------- Indexes ----------------
@app.post("/indexes")
def indexes():
    """إنشاء جميع الفهارس الثانوية."""
    client, db = open_db()
    try:
        created = create_all_indexes(db, quiet=True)
        return {"status": "ok", "indexes_created": created,
                "definitions": make_jsonable(INDEXES)}
    finally:
        client.close()


# ---------------- Queries ----------------
@app.get("/queries")
def list_queries():
    """قائمة الاستعلامات المتاحة."""
    return {"queries": [{
        "name": n, "description": q["description"], "index": q["index"]
    } for n, q in QUERIES.items()]}


@app.get("/queries/{name}")
def run_query_api(name: str, limit: int = 100):
    """تشغيل استعلام محدد بالاسم."""
    if name not in QUERIES:
        raise HTTPException(status_code=404,
                            detail=f"استعلام غير معروف. المتاح: {list(QUERIES)}")
    client, db = open_db()
    try:
        return make_jsonable(execute_query(db, name))
    finally:
        client.close()


# ---------------- Aggregations ----------------
@app.get("/aggregations")
def list_aggregations():
    """قائمة التقارير المتاحة."""
    return {"aggregations": list(AGGREGATIONS.keys())}


@app.get("/aggregations/{name}")
def run_aggregation_api(name: str):
    """تشغيل تقرير محدد بالاسم."""
    if name not in AGGREGATIONS:
        raise HTTPException(status_code=404,
                            detail=f"تقرير غير معروف. المتاح: {list(AGGREGATIONS)}")
    client, db = open_db()
    try:
        return make_jsonable(AGGREGATIONS[name](db))
    finally:
        client.close()


# ---------------- Materialized Views ----------------
@app.post("/refresh-mv")
def refresh_mv(request: RefreshMVRequest):
    """تحديث العروض المادية (تزايدي أو كامل)."""
    client, db = open_db()
    try:
        mv = MaterializedViewManager(db)
        if request.view == "daily_sales":
            result = {"daily_sales_summary": mv.refresh_daily_sales(request.incremental)}
        elif request.view == "top_products":
            result = {"top_products_summary": mv.refresh_top_products(request.incremental)}
        else:
            result = mv.refresh_all(request.incremental)
        return make_jsonable(result)
    finally:
        client.close()


# ---------------- Scheduled Jobs ----------------
@app.get("/jobs")
def list_jobs():
    """قائمة المهام المتاحة."""
    return {"jobs": [{
        "name": n, "description": j["description"],
        "interval_seconds": j["interval_seconds"]
    } for n, j in JOBS.items()]}


@app.post("/jobs/{name}/run")
def run_job_api(name: str, trigger: str = "api"):
    """تشغيل مهمة محددة يدوياً عبر API."""
    if name not in JOBS:
        raise HTTPException(status_code=404,
                            detail=f"مهمة غير معروفة. المتاح: {list(JOBS)}")
    client, db = open_db()
    try:
        entry = run_job(db, name, trigger=trigger)
        return make_jsonable(entry)
    finally:
        client.close()


# ---------------- Root ----------------
@app.get("/")
def root():
    return {"message": "Data Pipeline API",
            "docs": "/docs", "health": "/health",
            "endpoints": [
                "GET  /health",
                "POST /ingest",
                "POST /indexes",
                "GET  /queries",
                "GET  /queries/{name}",
                "GET  /aggregations",
                "GET  /aggregations/{name}",
                "POST /refresh-mv",
                "GET  /jobs",
                "POST /jobs/{name}/run",
            ]}