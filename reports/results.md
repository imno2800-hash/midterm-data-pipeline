# تقرير النتائج — Python Batch مقابل PySpark + أدلة المسار B

> جميع الأرقام من تشغيلات فعلية على جهاز واحد (Windows، Spark 3.5.9 `local[*]`، MongoDB 7.x localhost).
> التفاصيل الخام لكل تشغيل محفوظة في `reports/results.json`.

## 1 البيئة والملفات
| العنصر | القيمة |
|---|---|
| الملف الضخم | `orders_huge_mixed_quality.csv` — 12,650.32 MB — 30,000,000 سجل |
| العينة | `sample_100000.csv` — 42.18 MB — 100,000 سجل (Reservoir، seed=7) |
| Delta | `delta_001.csv` — 0.35 MB — 800 سجل (500 جديد + 300 محدَّث v2) |
| فاصل الـ Router | `SMALL_FILE_THRESHOLD_MB = 200` |

## 2 مقارنة المحركين — مرحلة Raw Load
| المقياس | Python Batch (العينة) | PySpark (الضخم) |
|---|---|---|
| السجلات | 100,000 | 30,000,000 |
| زمن التحميل | 6.2 ث | 1,866.8 ث |
| المعدل | ~16,250 سجل/ث | ~16,070 سجل/ث |
| الإعداد | batch_size=10,000 | partitions=99 |

**التحليل:** على جهاز واحد يتقارب المعدلان لأن القرص هو العنق الحاسم؛ قيمة Spark الحقيقية في معالجة ملف 12.6GB **بمسار واحد لا يُحمَّل في الذاكرة** عبر 99 partition وبـ Schema صريح بدون `inferSchema` ولا Pandas، بينما يتفوق Python Batch في الملفات الصغيرة بتجنب إقلاع JVM/الـ session (~30–60 ث). لذا اعتُمد الحد 200MB: العينة (42MB) → python_batch، الضخم (12.6GB) → pyspark، ويطبع الـ Router الحجم والمحرك والسبب في كل تشغيل.

## 3 الجودة والتصنيف على الضخم (run_20260827T223135Z)
| المقياس | القيمة |
|---|---|
| rows_read / raw_loaded | 30,000,000 |
| valid | 15,254,248 (50.85%) |
| corrected | 12,003,418 (40.01%) |
| quarantine | 2,742,334 (9.14%) |
| inserted / updated / unchanged | 27,169,206 / 0 / 88,460* |
| الزمن / المعدل | 2,807.08 ث / 10,687 سجل/ث |
| watermark بعد التشغيل | 2025-05-01T09:00:00 |

\* `unchanged=88,460`: مفاتيح `order_id` مكررة عبر دفعات مختلفة بنفس النسخة → سياسة «الأحدث يفوز» تعتبرها no-op آمنة (لا Duplicate؛ `verify` = 0 مفاتيح مكررة)، بينما المكررات **داخل الدفعة** عُزلت بـ `DUPLICATE_ORDER_ID` (1,634).

**معادلة القبول 6.11:** 15,254,248 + 12,003,418 + 2,742,334 = **30,000,000** ✔ (تُفحص آلياً `assert_consistency` لكل run_id).

**توزيع الأخطاء (error_case_counts):** UNKNOWN_PRICE 582,825 | INVALID_IMPOSSIBLE_DATE 582,816 | CORRUPTED_ITEMS_JSON 450,156 | MISSING_CUSTOMER_ID 450,084 | AMBIGUOUS_NEGATIVE_VALUE 449,566 | EMPTY_ITEMS 225,115 | MISSING_ORDER_ID 224,679 | MULTIPLE_CONFLICTING_ERRORS 224,541 | DUPLICATE_ORDER_ID 1,634.

## 4 أدلة Idempotency والمسار B
| # | التشغيل | run_id | inserted | updated | unchanged | watermark |
|---|---|---|---|---|---|---|
| 1 | الضخم (أول معالجة) | run_20260827T223135Z | 27,169,206 | 0 | 88,460 | 2025-05-01T09:00 |
| 2 | العينة — تشغيل 1 | run_20260829T100523Z | 274* | 0 | 91,137 | 2025-05-01T09:00 |
| 3 | العينة — تشغيل 2 (إعادة) | run_20260829T100934Z | **0** | **0** | 91,411 | ثابت |
| 4 | Delta#1 | delta_20260829T102458Z | 464 | 277 | 0 | تقدّم → 2026-08-29T10:24:04Z |
| 5 | Delta#1 إعادة | delta_20260829T102541Z | **0** | **0** | 741 | **ثابت** |

\* تشغيل العينة الأول جاء بعد معالجة الضخم، فمعظم مفاتيحه موجودة مسبقاً → `unchanged` غالباً: إثبات Idempotency **عبر التشغيلات**.
Delta#1: ‏464/277 وليس 500/300 لأن 59 سجلاً قذراً في الـ Delta عُزلت بنفس بوابة الجودة (Delta غير موثوق أعمى). إعادة Delta#1: صفر إدراج/تحديث ولا إعادة تطبيق تحديث تراكمي ✔.

**فحص المفاتيح المكررة:** `python -m src.main verify` → `validated=27,169,206 duplicate_business_keys=0` ✔

## 5 لقطات مطلوبة مرفقة (reports/screenshots/)
- Spark UI أثناء تحميل PySpark: ‏Jobs / Stages / Tasks / Executors (99 partition).
- MongoDB Compass: ‏orders_raw (وثيقة بحقول التتبع)، orders_validated (Unique Index + Validator)، orders_quarantine (error_codes/error_details/record_raw)، pipeline_metadata (watermark).
- ملخصات الطرفية للتشغيلات 1–5 أعلاه وملف `results.json`.

## 6 الخلاصة
الخط النيجه اختار المحرك صحيحاً تلقائياً، حمّل الضخم موازياً دون فقدان سجل، طبّق 9 قواعد تنظيف مع Audit Trail، عزل 9.14% بأسباب موثقة، وحافظ على معادلة 6.11 في كل تشغيل. أثبت المسار B تحميلًا تزايدًيا فعليًا (Delta فقط) بآلية `version/updated_at + watermark`، وعدّات inserted/updated/unchanged صادقة، وإعادة Delta بدون أي تكرار أثر — فيما بقيت `orders_raw` و`orders_quarantine` طبقتين تاريخيتين و`orders_validated` حالة نهائية idempotent.