"""المسار B: Watermark واكتشاف Delta (الـ Upsert والوعي بالنسخة في mongo_setup)."""
from __future__ import annotations
from src.mongo_setup import get_watermark, save_watermark  # إعادة تصدير للاختبارات

def filter_by_watermark(records, watermark):
    """السجلات الأحدث من الـ Watermark فقط؛ None يعني الكل."""
    if watermark is None: return list(records)
    return [r for r in records if str(r.get("updated_at") or "") > str(watermark)]

def max_updated_at(records):
    vals = [str(r["updated_at"]) for r in records if r.get("updated_at")]
    return max(vals) if vals else None