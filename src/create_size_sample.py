"""
create_size_sample.py — يستخرج عينة من الملف الضخم بحجم مستهدف تقريبي
(بالميجابايت) بدل عدد صفوف ثابت. مفيد لاختبار حدود File Router
(عتبة الـ SMALL_FILE_THRESHOLD_MB = 200) بدقة، أو لعمل اختبارات متوسطة
الحجم (زي 1 جيجا) أسرع بكثير من تشغيل الملف الضخم كامل (12+ جيجا).

قراءة/كتابة Streaming بالكامل (زي create_small_sample.py) — ما يحمّل
الملف الأصلي بالذاكرة أبدًا، بغض النظر عن حجمه.

الاستخدام:
    python src/create_size_sample.py --input data/orders_huge_mixed_quality.csv --target-mb 0000
"""

import argparse
import csv
import os
import sys


def create_size_sample(input_path: str, output_path: str, target_mb: float, check_every: int = 20000):
    """
    يقرأ input_path سطر سطر (streaming) ويكتب لـ output_path لين يوصل الحجم
    المستهدف تقريبًا (target_mb). يتحقق من الحجم الفعلي على القرص كل
    check_every صف (بدل كل صف، لتفادي بطء العمليات المتكررة على القرص).
    يرجع (عدد الصفوف المكتوبة, الحجم النهائي بالبايت).
    """
    target_bytes = target_mb * 1024 * 1024
    written_rows = 0

    with open(input_path, "r", encoding="utf-8-sig", newline="") as f_in:
        reader = csv.reader(f_in)
        header = next(reader)

        with open(output_path, "w", encoding="utf-8", newline="") as f_out:
            writer = csv.writer(f_out)
            writer.writerow(header)

            for row in reader:
                writer.writerow(row)
                written_rows += 1

                if written_rows % check_every == 0:
                    f_out.flush()
                    os.fsync(f_out.fileno())
                    current_size = os.path.getsize(output_path)
                    if current_size >= target_bytes:
                        break

    final_size = os.path.getsize(output_path)
    return written_rows, final_size


def main():
    parser = argparse.ArgumentParser(
        description="إنشاء عينة من ملف CSV ضخم بحجم مستهدف تقريبي (بالميجابايت)."
    )
    parser.add_argument("--input", required=True, help="مسار ملف الـ CSV الضخم")
    parser.add_argument(
        "--target-mb", type=float, required=True, help="الحجم المستهدف تقريبًا بالميجابايت"
    )
    parser.add_argument(
        "--output",
        default=None,
        help="مسار ملف الخرج (اختياري، الافتراضي: data/<name>_<target>mb.csv)",
    )
    args = parser.parse_args()

    if not os.path.exists(args.input):
        print(f"[خطأ] الملف غير موجود: {args.input}", file=sys.stderr)
        sys.exit(1)

    if args.output:
        output_path = args.output
    else:
        base, ext = os.path.splitext(args.input)
        output_path = f"{base}_{int(args.target_mb)}mb{ext}"

    print(f"[بدء] قراءة streaming من: {args.input}")
    print(f"[هدف] استخراج ~{args.target_mb} MB إلى: {output_path}")

    written_rows, final_size = create_size_sample(args.input, output_path, args.target_mb)

    size_mb = final_size / (1024 * 1024)
    print(f"[تم] كُتب {written_rows:,} صف | حجم الملف الناتج الفعلي: {size_mb:.2f} MB")


if __name__ == "__main__":
    main()
