"""عينة صغيرة قابلة لإعادة الإنتاج من الملف الضخم (بند 6.1) — Reservoir Sampling."""
import argparse, csv, random

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--input", required=True)
    ap.add_argument("--rows", type=int, default=100000)
    ap.add_argument("--output", default=None)
    ap.add_argument("--seed", type=int, default=7)
    a = ap.parse_args()
    out = a.output or f"data/sample_{a.rows}.csv"
    rnd = random.Random(a.seed)
    reservoir, i = [], 0
    with open(a.input, encoding="utf-8-sig", newline="") as f:
        reader = csv.reader(f)
        header = next(reader)
        for row in reader:
            i += 1
            if len(reservoir) < a.rows: reservoir.append(row)
            else:
                j = rnd.randint(0, i - 1)
                if j < a.rows: reservoir[j] = row
    with open(out, "w", encoding="utf-8", newline="") as o:
        w = csv.writer(o); w.writerow(header); w.writerows(reservoir)
    print(f"[sample] written={out} rows={min(a.rows, i)} seed={a.seed}")

if __name__ == "__main__":
    main()