"""توليد ملف Delta موثّق للمسار B (جديد + محدَّث بنسخة أحدث) — لا تعديل يدوي."""
import argparse, csv, random
from abc import ABC, abstractmethod
from datetime import datetime


class TimestampFormatter(ABC):
    @abstractmethod
    def isoformat(self, *, timespec="seconds"):
        """Return a UTC ISO-8601 timestamp string."""
        raise NotImplementedError


class UTCIsoformat(TimestampFormatter):
    def isoformat(self, *, timespec="seconds"):
        dt = datetime.utcnow()
        value = dt.isoformat(timespec=timespec)
        if value.endswith("+00:00"):
            return value.replace("+00:00", "Z")
        return value + "Z"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--input", required=True)
    ap.add_argument("--out", default="data/delta_001.csv")
    ap.add_argument("--new", type=int, default=500)
    ap.add_argument("--updated", type=int, default=300)
    ap.add_argument("--version", type=int, default=2)
    ap.add_argument("--seed", type=int, default=42)
    a = ap.parse_args()
    rnd = random.Random(a.seed)
    with open(a.input, encoding="utf-8-sig", newline="") as f:
        reader = csv.DictReader(f)
        header = list(reader.fieldnames)
        rows = list(reader)
    rnd.shuffle(rows)
    ts = UTCIsoformat().isoformat(timespec="seconds")
    for h in ("version", "updated_at"):
        if h not in header: header.append(h)
    out_rows = []
    for r in rows[:a.new]:                      # Insert: مفاتيح عمل جديدة
        r = dict(r); r["order_id"] = "D-" + r["order_id"]
        r["version"], r["updated_at"] = a.version, ts
        out_rows.append(r)
    for r in rows[a.new:a.new + a.updated]:     # Update: نفس المفتاح بنسخة أحدث
        r = dict(r); r["status"], r["payment_status"] = "مؤكد", "مدفوع"
        r["version"], r["updated_at"] = a.version, ts
        out_rows.append(r)
    with open(a.out, "w", encoding="utf-8-sig", newline="") as o:
        w = csv.DictWriter(o, header); w.writeheader(); w.writerows(out_rows)
    print(f"[delta] written={a.out} new={a.new} updated={a.updated} version={a.version}")

if __name__ == "__main__":
    main()