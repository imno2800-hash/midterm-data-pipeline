"""قياسات وفق البند 6.12 + معادلة القُبول 6.11."""
from __future__ import annotations
import json, time
from config import settings

def new_run_id(prefix="run"):
    return f"{prefix}_{time.strftime('%Y%m%dT%H%M%SZ', time.gmtime())}"

class PipelineMetrics:
    def __init__(self, run_id, engine_used, file_name=None, file_size_mb=None,
                 batch_size=None, partitions=None):
        self.run_id, self.engine_used = run_id, engine_used
        self.file_name, self.file_size_mb = file_name, file_size_mb
        self.batch_size, self.partitions = batch_size, partitions
        self.rows_read = self.raw_loaded = 0
        self.valid_count = self.corrected_count = self.quarantine_count = 0
        self.inserted_count = self.updated_count = self.unchanged_count = 0
        self.error_case_counts = {}
        self.watermark, self.status = None, "RUNNING"
        self._t0 = time.perf_counter()

    def record_insert(self, n=1): self.inserted_count += n
    def record_update(self, n=1): self.updated_count += n
    def record_unchanged(self, n=1): self.unchanged_count += n
    def add_errors(self, codes):
        for c in codes:
            self.error_case_counts[c] = self.error_case_counts.get(c, 0) + 1
    def finish(self, status="SUCCESS"):
        self.status = status
        self.seconds_elapsed = round(time.perf_counter() - self._t0, 3)
    def to_dict(self):
        el = getattr(self, "seconds_elapsed", round(time.perf_counter() - self._t0, 3))
        return {"run_id": self.run_id, "file_name": self.file_name,
                "file_size_mb": self.file_size_mb, "engine_used": self.engine_used,
                "rows_read": self.rows_read, "raw_loaded": self.raw_loaded,
                "valid_count": self.valid_count, "corrected_count": self.corrected_count,
                "quarantine_count": self.quarantine_count,
                "elapsed_seconds": el,
                "throughput": round(self.rows_read / el, 2) if el else 0,
                "batch_size": self.batch_size, "partitions": self.partitions,
                "error_case_counts": self.error_case_counts,
                "inserted_count": self.inserted_count, "updated_count": self.updated_count,
                "unchanged_count": self.unchanged_count,
                "watermark": self.watermark, "status": self.status}

def save_results(m):
    p = settings.REPORTS_DIR / "results.json"
    data = json.loads(p.read_text(encoding="utf-8")) if p.exists() else []
    data.append(m.to_dict())
    p.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")

def assert_consistency(d):
    assert d["rows_read"] == d["valid_count"] + d["corrected_count"] + d["quarantine_count"], \
        "خرق معادلة القاست 6.11"