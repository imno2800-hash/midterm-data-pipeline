<div align="center">

# خط بيانات نيجه لمعالجة طلبات متجر إلكتروني
### Hybrid ELT Pipeline — Python Batch • Apache Spark • MongoDB

**جامعة الرازي — مقرر البيانات الضخمة — المشروع النصفي العملي**
المستوى الرابع — تخصص الذكاء الاصطناعي — فريق من 3 طلاب

![Python](https://img.shields.io/badge/Python-3.12-blue.svg)
![Spark](https://img.shields.io/badge/PySpark-3.5-orange.svg)
![MongoDB](https://img.shields.io/badge/MongoDB-localhost-green.svg)
![Path](https://img.shields.io/badge/Advanced%20Path-B-purple.svg)
![Records](https://img.shields.io/badge/Processed-30M-blueviolet.svg)
![Tests](https://img.shields.io/badge/Tests-22%2F22-brightgreen.svg)

</div>

> **English abstract:** A hybrid ELT pipeline that ingests a 12.6 GB dirty CSV
> (30,000,000 orders) via an automatic File Router (Python Batch for small files,
> PySpark for large ones), stores everything raw-first into MongoDB, then cleans,
> classifies (Valid / Corrected / Quarantined) and writes idempotent, version-aware
> upserts. Advanced Path B implemented: true incremental Delta loading with
> watermark/version handling and repeatable, duplicate-free re-runs.

---

## المحتويات

1. فكرة المشروع وأهدافه
2. المبادئ الحاكمة
3. المعمارية والتدفق المنطقي
4. هيكل المستودع
5. المتطلبات والتثبيت
6. الإعداد ومتغيرات البيئة
7. دليل التشغيل
8. قواعد التنظيف والعزل
9. طبقات MongoDB
10. النتائج والمقاييس
11. Idempotency والمسار المتقدم B
12. الاختبارات
13. سيناريو العرض الحي
14. خريطة الأدلة مقابل متطلبات الوثيقة
15. دروس مكتسبة

---

## 1 فكرة المشروع وأهدافه

يستقبل النظام ملف CSV غير نظيف لطلبات متجر إلكتروني، يختار محرك التحميل
أنسب تلقائياً حسب حجم الملف، يحمّل **كل** السجلات إلى الطبقة الخام قبل أي
تنظيف، ثم ينظّف ويصحّح ويصنّف ويكتب كتابةً نهائية آمنة قابلة لإعادة التشغيل —
مع قياس الزمن والمعدل والتقسيمات لكل تشغيل، ودون فقدان أي سجل سيئ.

## 2 المبادئ الحاكمة

1. **ELT أولاً:** التحميل إلى `orders_raw` «كما وصل» قبل أي قاعدة جودة.
2. **لا حذف:** كل سجل ينتهي إما في `orders_validated` أو `orders_quarantine` مع سبب موثق.
3. **Idempotency:** إعادة تشغيل نفس المدخل لا تزيد السجلات التجارية ولا تغيّر الحالة النهائية.
4. **نقطة تشغيل واحدة** وRouter واحد يختار المحرك ويطبع الحجم والمحرك والسبب.
5. **الإعداد خارج الكود:** `config/settings.py` + Environment Variables.

## 3 المعمارية والتدفق المنطقي

```
Provided Dirty CSV
        |
        v
File Router (size <= 200 MB ?)
   |                |
python_batch      pyspark
   |                |
   +-------+--------+
           v
     orders_raw            (ELT: raw-first, no cleaning)
           v
Cleaning + Validation      (9 rules + Audit Trail)
   |            |
   |            v
   |     orders_quarantine  (error_codes + error_details + record_raw)
   v
Idempotent Upsert (version-aware)
   v
orders_validated           (Unique Index + Schema Validator)
   v
Metrics -> reports/results.json + pipeline_metadata (watermark)
```

التفصيل الكامل: [`docs/architecture.md`](docs/architecture.md)

## 4 هيكل المستودع

```
midterm-data-pipeline/
|-- README.md
|-- requirements.txt
|-- keep_awake.ps1
|-- config/
|   `-- settings.py
|-- data/                      # الملف الضخم مقدَّم ولا يُرفع إلى GitHub
|-- docs/
|   `-- architecture.md
|-- reports/
|   |-- results.json           # مقاييس كل تشغيل
|   |-- results.md             # تقرير المقارنة والتحليل
|   `-- screenshots/           # Compass + Spark UI
|-- src/
|   |-- main.py                # Orchestrator: run / verify
|   |-- file_router.py
|   |-- create_small_sample.py # Reservoir Sampling قابل لإعادة الإنتاج
|   |-- create_delta.py        # توليد Delta موثق (Path B)
|   |-- batch_loader.py
|   |-- spark_loader.py
|   |-- quality_rules.py       # المرجع الوحيد للقواعد (لكلا المحركين)
|   |-- elt_pipeline.py
|   |-- incremental_loader.py  # watermark / Path B
|   |-- mongo_setup.py
|   |-- metrics.py
|   `-- run_quality_from_raw.py# جودة الضخم قابلة للاستئناف (checkpoint)
`-- tests/                     # 22 اختباراً
```

## 5 المتطلبات والتثبيت

**المتطلبات المسبقة:** Python 3.12+ ، MongoDB 6/7 على `localhost:27017` ،
JDK 17 ، Spark 3.5 محلي.

```powershell
git clone <YOUR_REPO_URL>
cd midterm-data-pipeline
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

> ملاحظة: يُحمَّل MongoDB Spark Connector **10.4.1** تلقائياً عبر
> `spark.jars.packages` (النسخة المتوافقة مع Spark 3.5).

## 6 الإعداد ومتغيرات البيئة

| المتغير | الافتراضي | الغرض |
|---|---|---|
| `MONGODB_URI` | `mongodb://localhost:27017` | سلسلة الاتصال |
| `MONGODB_DATABASE` | `midterm_data_pipeline` | اسم قاعدة البيانات |
| `SMALL_FILE_THRESHOLD_MB` | `200` | فاصل الـ Router (تبريره في `results.md`) |
| `BATCH_SIZE` | `10000` | حجم دفعات Python Batch |
| `SPARK_MASTER` | `local[*]` | وضع محلي وفق المسار B |
| `SPARK_SHUFFLE_PARTITIONS` | `8` | ضبط Shuffle |

## 7 دليل التشغيل

### 7.1 عينة قابلة لإعادة الإنتاج
```powershell
python -m src.create_small_sample --input data/orders_huge_mixed_quality.csv --rows 100000 --output data/samples/sample_100000.csv
```

### 7.2 تشغيل كامل (Router يختار المحرك)
```powershell
# ملف صغير -> python_batch
python -m src.main run --input data/samples/sample_100000.csv
# ملف ضخم -> pyspark
python -m src.main run --input data/orders_huge_mixed_quality.csv
```

### 7.3 جودة الضخم مع استئناف بعد أي انقطاع
```powershell
python -m src.run_quality_from_raw --run-id <RUN_ID> --resume
```

### 7.4 الفحوصات والاختبارات
```powershell
python -m src.main verify     # لا مفاتيح تجارية مكررة
pytest -q                     # 22/22
```

### 7.5 المسار المتقدم B (Delta)
```powershell
python -m src.create_delta --input data/samples/sample_100000.csv --out data/samples/delta_001.csv
python -m src.main run --input data/samples/delta_001.csv --delta
python -m src.main run --input data/samples/delta_001.csv --delta   # إثبات Idempotency
```

### 7.6 لقطات Spark UI
```powershell
python -m src.spark_loader --input data/samples/sample_100000.csv --collection spark_ui_demo --pause 180
# أثناء الإيقاف المؤقت: افتح http://localhost:4040
```

## 8 قواعد التنظيف والعزل

**قواعد التنظيف الآلي (9):** الأرقام العربية، توحيد العملة إلى `YER`،
لواحق الآلاف، الأسعار الكلامية المعروفة فقط، توحيد الهاتف، إصلاح التكرار
الواضح في البريد دون عزل، توحيد التاريخ إلى صيغة ISO، Trim وتوحيد
المرادفات، وإعادة حساب إجمالي الطلب من العناصر والتوصيل.

**رموز العزل (9):** `MISSING_ORDER_ID` ، `MISSING_CUSTOMER_ID` ،
`INVALID_IMPOSSIBLE_DATE` ، `CORRUPTED_ITEMS_JSON` ، `EMPTY_ITEMS` ،
`UNKNOWN_PRICE` ، `AMBIGUOUS_NEGATIVE_VALUE` ، `DUPLICATE_ORDER_ID` ،
`MULTIPLE_CONFLICTING_ERRORS`.

كل سجل مصحح يحمل `quality_status: corrected` ومصفوفة `corrections` توثّق
الحقل والقيمة الأصلية والمصححة ورمز القاعدة (Audit Trail).

## 9 طبقات MongoDB

| Collection | المحتوى | القيود |
|---|---|---|
| `orders_raw` | كل السجلات + حقول التتبع الستة | بدون Validator وبدون Unique Index |
| `orders_validated` | السليم والمصحح + Audit Trail | Unique Index على `order_id` + `$jsonSchema` |
| `orders_quarantine` | غير القابل للتصحيح | `error_codes` + `error_details` + `record_raw` |
| `pipeline_metadata` | watermark + وثائق التشغيل | — |

## 10 النتائج والمقاييس

| المؤشر | Python Batch (عينة 42 MB) | PySpark (الضخم 12.6 GB) |
|---|---|---|
| السجلات | 100,000 | 30,000,000 |
| زمن التحميل | 6.2 ث | 1,866.8 ث |
| المعدل | ~16,250 سجل/ث | ~16,070 سجل/ث |
| الإعداد | `batch_size=10000` | `partitions=99` |

**الجودة على الضخم:** valid ‏50.85% ، corrected ‏40.01% ، quarantine ‏9.14% ،
بزمن 2,807 ث ومعدل 10,687 سجل/ث، ومعادلة القبول محققة لكل `run_id`.
التحليل الكامل: [`reports/results.md`](reports/results.md) —
والخام في [`reports/results.json`](reports/results.json).

## 11 Idempotency والمسار المتقدم B

| التجربة | inserted | updated | unchanged |
|---|---|---|---|
| الضخم (أول معالجة) | 27,169,206 | 0 | 88,460 |
| إعادة العينة | 0 | 0 | 91,411 |
| Delta#1 (Insert+Update) | 464 | 277 | 0 |
| إعادة Delta#1 | 0 | 0 | 741 |

آلية الكشف: `updated_at` + `version` مع **watermark** محفوظ في
`pipeline_metadata`؛ سياسة «الأحدث يفوز» عند التعارض؛ الـ Delta يمر بنفس
بوابة الجودة؛ وإعادة نفس الـ Delta لا تُحدث أي تكرار أو إعادة تطبيق.

## 12 الاختبارات

`pytest -q` → **22/22** : قواعد التنظيف، التصنيف ثلاثي الحالات،
Idempotency لعمليات Upsert (insert / unchanged / update / older-ignored)،
وWatermark.

## 13 سيناريو العرض الحي

| # | الخطوة | الدليل |
|---|---|---|
| 1 | العينة عبر Python Batch | سطر الـ Router |
| 2 | بيانات Raw قبل التنظيف | Compass: `orders_raw` |
| 3 | أمثلة سليم/مصحح/معزول | وثائق من الطبقات الثلاث |
| 4 | الضخم عبر PySpark | ملخص التحميل |
| 5 | Spark UI | `reports/screenshots/` |
| 6 | المجموعات النهائية | Compass + `results.json` |
| 7 | المقاييس | `reports/results.md` |
| 8 | Idempotency وUpsert | إعادة التشغيل + `verify` |
| 9 | المسار المتقدم B | جدول التجارب أعلاه |

## 14 خريطة الأدلة مقابل متطلبات الوثيقة

| البند | الدليل |
|---|---|
| عينة → Python Batch / ضخم → PySpark | تشغيلات 7.2 + سطر Router يطبع الحجم والسبب |
| Raw أولاً + حقول التتبع | 6 حقول كاملة في كل وثيقة raw |
| 8+ قواعد تنظيف + Audit Trail | قسم 8 + مصفوفة `corrections` |
| Quarantine بأسباب | `error_codes` + `error_details` + `record_raw` |
| معادلة القبول لكل run_id | `assert_consistency` تلقائياً لكل تشغيل |
| Upsert + Unique Index + إعادة آمنة | `verify` = 0 مكررات + تجارب الإعادة |
| قياسات كاملة | `reports/results.json` |
| المسار B | Initial + Delta + إعادة Delta (قسم 11) |

## 15 دروس مكتسبة

- توافق الإصدارات حاسم: Spark 3.5 يتطلب Connector ‏10.3+ (خطأ
  `NoSuchMethodError` مع 10.2.2).
- `multiLine=False` يحافظ على تقسيم الملف الضخم (99 partition بدلاً من 1).
- جودة الضخم عبر Python-UDF داخل Spark غير واقعية (~83 ساعة نظرياً)؛
  الحل: جودة دفعات بعمليات Bulk فوق الطبقة الخام.
- التشغيلات الطويلة تحتاج checkpoint استئناف + حماية من سكون النظام
  (`keep_awake.ps1`).

---

<div align="center">

**إعداد فريق من 3 طلاب — جامعة الرازي — مقرر البيانات الضخمة**

</div>

## الفريق وتوزيع العمل
| العضو | الملكية | دليلها في المستودع |
|---|---|---|
| الطالب الأول | النواة والتكامل والـ Spark | commits على `src/main.py` و`spark_loader.py` |
| الطالب الثاني | قواعد الجودة والاختبارات | commits على `quality_rules.py` و`tests/` |
| الطالب الثالث | المسار B والتقارير | commits على `incremental_loader.py` و`reports/` |
مع ملاحظة: كل عضو ملمّ بجميع الأجزاء وقادر على شرحها

---

# الجزء الثاني — إضافات المشروع النهائي 

كل الإضافات فوق المشروع النصفي في نفس المستودع: `src/final/` + `src/api/`.
لا توجد أي قيم مثبتة في الكود — كل الباراميترات تُستخرج ديناميكياً من البيانات.

## التثبيت والتشغيل السريع
```powershell
pip install -r requirements.txt
```

## 1) الاستعلامات والفهارس + Explain
- 5 استعلامات تشغيلية: `src/final/queries.py`
- 4 فهارس (منها Compound واحد): `src/final/indexes.py`
- تحليل explain قبل/بعد لثلاثة استعلامات مع سبب كل فهرس:
```powershell
python -m src.final.explain_analysis
```
النتيجة: `reports/final/explain_results.json` — التحوّل COLLSCAN → IXSCAN
(مثال فعلي: فحص 27M وثيقة/88 ثانية → 959 مفتاحاً/0.4 ثانية).

## 2) تقارير Aggregation (5)
```powershell
python -m src.final.aggregations                      # الكل
python -m src.final.aggregations --name top_products  # تقرير واحد
```
التقارير: best_customers، sales_by_city، sales_by_period، top_products،
requests_distribution — تُحفظ في `reports/final/aggregation_reports.json`.

## 3) العروض المادية (Materialized Views)
عرضان: `daily_sales_summary` و`top_products_summary`.
```powershell
python -m src.final.materialized_views --action full-rebuild  # أول بناء
python -m src.final.materialized_views --action refresh       # تزايدي فقط
python -m src.final.materialized_views --action status
```
**آلية التحديث التزايدي:** لكل عرض watermark في `mv_metadata`؛ عند refresh
تُستخرج «المجموعات المتأثرة» فقط (الأيام / SKUs الواردة في بيانات أحدث من
الـ watermark) ويُعاد حسابها من المصدر ثم upsert — بدون إعادة بناء من الصفر.

## 4) المهام المجدولة
مهمتان: `refresh_materialized_views` (كل 300ث) و`generate_periodic_report`
(كل 600ث). كل تنفيذ يُسجَّل في `job_logs`: بداية/نهاية/مدة/حالة/نتيجة/خطأ.
```powershell
python -m src.final.scheduled_jobs --run refresh_materialized_views  # يدوي
python -m src.final.scheduled_jobs --daemon --stop-after 12          # تلقائي
python -m src.final.scheduled_jobs --logs 5                          # السجلات
```

## 5) الواجهة الموحدة (FastAPI)
```powershell
python -m uvicorn src.api.main:app --host 127.0.0.1 --port 8000
```
Swagger UI: `http://localhost:8000/docs`

| Method | Path | الوظيفة |
|---|---|---|
| GET | `/health` | صحة النظام وعدّادات المجموعات |
| POST | `/ingest` | تشغيل **نفس pipeline النصفي** على ملف جديد |
| POST | `/indexes` | إنشاء الفهارس |
| GET | `/queries` / `/queries/{name}` | قائمة/تشغيل الاستعلامات |
| GET | `/aggregations` / `/aggregations/{name}` | قائمة/تشغيل التقارير |
| POST | `/refresh-mv` | تحديث العروض (تزايدي/كامل) |
| GET | `/jobs` | قائمة المهام |
| POST | `/jobs/{name}/run` | تشغيل مهمة |

## 6) الإعداد
انسخ `.env.example` إلى `.env` وعدّل ما يلزم — بدون أي بيانات حساسة.