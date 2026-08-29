# معمارية النظام — خط بيانات نتيجه (ELT)

> جامعة الرازي — مقرر البيانات الضخمة — المشروع النصفي العملي
> **المسار المتقدم B:** التحميل التزايدي والموثوقية المتقدمة | بيئة جهاز واحد (Spark `local[*]`)

## 1 المبادئ الحاكمة
1. **ELT أولاً:** كل سجل يصل إلى `orders_raw` «كما وصل» قبل أي تنظيف؛ لا يُحذف أي سجل سيئ أبداً — ينتهي إما في `orders_validated` (سليم/مصحح) أو `orders_quarantine` (مع سبب موثق).
2. **عدم فقدان البيانات:** لا إسقاط للسجلات أثناء التحميل الأولي؛ الفصل الكامل بين منطق التحميل والتنظيف والكتابة.
3. **Idempotency:** إعادة تشغيل نفس المدخل لا تزيد السجلات التجارية ولا تغيّر الحالة النهائية.
4. **محرك واحد لكل ملف عبر Router واحد:** لا برنامجان منفصلان؛ نقطة تشغيل واحدة (`src/main.py`) تختار المحرك حسب الحجم.
5. **الإعدادات خارج الكود:** `config/settings.py` + Environment Variables.

## 2 التدفق المنطقي

```
Provided Dirty CSV
        │
        ▼
 File Router (size <= 200MB ?)
      │           │
 python_batch   pyspark
      │           │
      ▼           ▼
   orders_raw  (ELT: telصو amk — بدون تنظيف)
        │
        ▼
 Cleaning + Validation (9 قواعد + Audit Trail)
      │        │
      │        ▼
      │   orders_quarantine (error_codes + error_details + record_raw)
      ▼
 Idempotent Upsert (version-aware)
      ▼
 orders_validated (Unique Index + Schema Validator)
      │
      ▼
 Metrics → reports/results.json + pipeline_metadata
```

## 3 هيكل المستودع ومسؤوليات الوحدات

| الوحدة | المسؤولية |
|---|---|
| `src/main.py` | Orchestrator رفيع: subcommands ‏`run / verify`؛ ترتيب المراحل؛ `try/finally` لإغلاق Spark/Mongo؛ رسائل تقدم |
| `src/file_router.py` | فحص الحجم، اختيار المحرك، طباعة الحجم/المحرك/السبب (بند 6.2) |
| `src/create_small_sample.py` | عينة قابلة لإعادة الإنتاج عبر **Reservoir Sampling** (بذرة ثابتة) — يمنع العينة اليدوية (6.1) |
| `src/batch_loader.py` | قراءة CSV Streaming عبر `csv.DictReader` + `insert_many` بدفعات؛ طباعة رقم الدفعة/العدد/الزمن/المعدل؛ معالجة خطأ الدفعة دون إخفاء السبب (6.3) |
| `src/spark_loader.py` | DataFrame API + Schema صريح (حقول حساسة String)؛ `zipWithIndex` لـ `source_row_number`؛ `raw_record` عبر `to_json(struct)`؛ كتابة متوازية عبر MongoDB Spark Connector **10.4.1**؛ تسجيل partitions/زمن/معدل؛ بدون repartition غير مبرر (6.4) |
| `src/quality_rules.py` | المرجع الوحيد لقواعد التنظيف والتصنيف (يستخدمه المحركان)؛ 9 قواعد + 9 رموز عزل + Audit Trail |
| `src/elt_pipeline.py` | مرحلة الجودة: `_apply_records` (فصل PASS/FAIL، بناء وثائق validated مع `corrections`، bulk upsert، حفظ quarantine)؛ مسار Spark متوفر للقراءة بفلتر `run_id` |
| `src/incremental_loader.py` | المسار B: ‏`filter_by_watermark`، `max_updated_at`، إعادة تصدير `get/save_watermark` |
| `src/mongo_setup.py` | الفهارس والـ Validators؛ `classify_upsert` بوعي النسخة؛ `bulk_upsert_validated`؛ `save_quarantine_batch`؛ حفظ/قراءة الـ watermark |
| `src/metrics.py` | حقول القياس وفق 6.12؛ `assert_consistency` (معادلة 6.11)؛ إلحاق النتائج إلى `reports/results.json` |
| `src/run_quality_from_raw.py` | تشغيل جودة **قابل للاستئناف** على raw موجود (checkpoint بعد كل دفعة، تخطي بالترتيب الطبيعي، `no_cursor_timeout` + جلسة صريحة) |
| `src/create_delta.py` | توليد ملف Delta موثق (جديد + محدَّث بنسخة أحدث) — لا تعديل يدوي للبيانات |
| أدوات تشغيلية | `get_run_id.py`، `check_state.py`، `make_checkpoint_from_db.py`، `keep_awake.ps1` |

## 4 طبقات MongoDB

| Collection | المحتوى | القيود |
|---|---|---|
| `orders_raw` | كل السجلات كما وصلت + `run_id, source_file, source_row_number, ingested_at, engine_used, raw_record` | **بدون** Validator و**بدون** Unique Index (طبقة تاريخية) |
| `orders_validated` | السجلات السليمة/المصححة + `quality_status` + `corrections` + `version/updated_at/last_run_id` | Unique Index على `order_id` + `$jsonSchema` (quality_status ∈ {valid, corrected}) |
| `orders_quarantine` | السجلات غير القابلة للتصحيح | تحتوي `error_codes[] + error_details[] + record_raw` |
| `pipeline_metadata` | وثيقة `_id="watermark"` (value/last_run_id/updated_at) + وثائق `type="run"` لكل تشغيل | — |

## 5 قواعد التنظيف (9) ورموز العزل (9)
**القواعد:** ARABIC_DIGITS، CURRENCY_NORMALIZATION (→ YER)، THOUSANDS_SEPARATOR، PRICE_WORDS (قيم معروفة فقط)، PHONE_NORMALIZATION، EMAIL_REPEATED_SYMBOLS (إصلاح الواضح فقط دون عزل)، DATE_NORMALIZATION (→ ISO)، SYNONYMS_TRIM، ORDER_TOTAL_RECHECK (إعادة الحساب من العناصر+التوصيل عند صلاح المكونات).
**رموز العزل:** MISSING_ORDER_ID، MISSING_CUSTOMER_ID، INVALID_IMPOSSIBLE_DATE، CORRUPTED_ITEMS_JSON، EMPTY_ITEMS، UNKNOWN_PRICE، AMBIGUOUS_NEGATIVE_VALUE، DUPLICATE_ORDER_ID، MULTIPLE_CONFLICTING_ERRORS (عند تعدد الأخطاء الجوهرية).
**Audit Trail:** كل سجل مصحح يحمل `quality_status:"corrected"` ومصفوفة `corrections[{field, original_value, corrected_value, rule_code}]`.

## 6 سياسة Upsert والنسخ (بند 6.10)
- **Stable Business Key:** `order_id` مع Unique Index.
- **Upsert بوعي النسخة** (`classify_upsert`): قراءة حالة موجودة واحدة لكل دفعة (`$in` مع projection) ثم قرار محلي: غير موجود → INSERT؛ نسخة/`updated_at` أحدث → UPDATE؛ وإلا → UNCHANGED. لا check-then-insert سباقِي.
- **المكررات:** ضمن الدفعة الواحدة → عزل `DUPLICATE_ORDER_ID`؛ عبر الدفعات/التشغيلات بنفس النسخة → `unchanged` (سياسة «الأحدث يفوز» الموثقة).

## 7 المسار B — التحميل التزايدي
1. **Initial Load:** تحميل كامل للضخم (30M) عبر PySpark ثم جودة كاملة.
2. **Delta فقط:** ملف `delta_001.csv` (500 جديد بمفاتيح `D-…` + 300 محدَّث `version=2, updated_at=now`) يولّده سكربت موثق.
3. **آلية الكشف:** `updated_at/version` + **watermark** محفوظ في `pipeline_metadata` (يتقدم بعد كل Delta ويستقر عند الإعادة).
4. **Upsert على Delta فقط** مع تسجيل inserted/updated/unchanged لكل تشغيل، وتمرير الـ Delta عبر **نفس بوابة الجودة** (Delta غير موثوق أعمى).
5. **إعادة نفس Delta** → Idempotent: لا Duplicate، لا زيادة، لا إعادة تطبيق تحديث تراكمي (حارس النسخة).
6. **التجارب الثلاث الموثوقة:** Initial Load ← Delta#1 (Insert+Update) ← إعادة Delta#1. النتائج في `reports/results.md`.

## 8 الموثوقية والتشغيل (دروس مكتسبة)
- **استئناف بعد الانهيار:** checkpoint JSON بعد كل دفعة (processed + العدّات)؛ الاستئناف بتخطي بالترتيب الطبيعي الثابت؛ إعادة بناء العدّات من قاعدة البيانات (`quality_status` و`$unwind error_codes`).
- **مؤشرات MongoDB الطويلة:** `no_cursor_timeout=True` **مع جلسة صريحة** (تحذير pymongo) وإغلاق في `finally`.
- **توافق الإصدارات:** Spark 3.5 يتطلب Mongo Connector ≥ 10.3 (خطأ `NoSuchMethodError RowEncoder` مع 10.2.2) → اعتُمد 10.4.1.
- **تقسيم الملف:** `multiLine=False` حتى لا يصبح CSV الضخم partition واحداً (99 partitions实测).
- **جودة الضخم:** تجنّب Python-UDF داخل Spark (≈83 ساعة نظرياً)؛ الجودة على الضخم عبر Python Batch فوق `orders_raw` بعمليات bulk موازية منطقياً ومعدّل 10,687 سجل/ث — بينما **التحميل الضخم نفسه** تم بـ PySpark وفق 6.4.
- **منع سكون الجهاز:** `powercfg` (مهلات=أبداً، غطاء=لا شيء) + `keep_awake.ps1` عبر `SetThreadExecutionState(0x80000003u)`.

## 9 الاختبارات
`pytest -q` → 22/22: ‏`test_cleaning_rules` (القواعد)، `test_classification` (valid/corrected/quarantined/mكررات)، `test_idempotency` (`classify_upsert`: insert→unchanged→update→older-ignored)، `test_watermark`.

## 10 أوامر التشغيل
```powershell
python -m src.create_small_sample --input data/orders_huge_mixed_quality.csv --rows 100000 --output data/samples/sample_100000.csv
python -m src.main run --input data/samples/sample_100000.csv          # python_batch
python -m src.main run --input data/orders_huge_mixed_quality.csv      # pyspark
python -m src.run_quality_from_raw --run-id <RUN_ID> [--resume]        # جودة الضخم قابلة للاستئناف
python -m src.main verify                                              # فحص المفاتيح المكررة
python -m src.create_delta --input data/samples/sample_100000.csv --out data/samples/delta_001.csv
python -m src.main run --input data/samples/delta_001.csv --delta      # ×2 لإثبات Idempotency
```