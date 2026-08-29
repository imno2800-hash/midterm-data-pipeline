"""وجّه واحد يختار المحرك حسب الحجم (بند 6.2)."""
from __future__ import annotations
from dataclasses import dataclass
from pathlib import Path
from config import settings

@dataclass
class RouteInfo:
    path: Path; name: str; size_mb: float; engine: str; run_id: str

def choose_engine(size_mb: float) -> str:
    return "python_batch" if size_mb <= settings.SMALL_FILE_THRESHOLD_MB else "pyspark"

def inspect(path, run_id: str) -> RouteInfo:
    p = Path(path)
    if not p.exists(): raise FileNotFoundError(f"الملف غير موجود: {p}")
    size = p.stat().st_size / (1024 * 1024)
    return RouteInfo(p, p.name, round(size, 2), choose_engine(size), run_id)

def print_route(r: RouteInfo):
    print(f"[router] file={r.name} | size_mb={r.size_mb} | "
          f"threshold={settings.SMALL_FILE_THRESHOLD_MB} | engine={r.engine} | "
          f"reason={'size<=threshold' if r.engine == 'python_batch' else 'size>threshold'}",
          flush=True)