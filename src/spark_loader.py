"""تحميل الملفات الكبيرة إلى orders_raw عبر PySpark + MongoDB Spark Connector (بند 6.4/6.5)."""
from __future__ import annotations
import time
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType
from config import settings

DATA_COLUMNS = ["order_id", "order_date", "status", "customer_id", "customer_name",
                "customer_phone", "customer_email", "city", "district", "delivery_type",
                "delivery_cost", "payment_method", "payment_status", "payment_amount",
                "currency", "total_amount", "items_json"]

def build_raw_schema():
    return StructType([StructField(c, StringType(), True) for c in DATA_COLUMNS])

def create_spark_session():
    spark = (
        SparkSession.builder
        .appName(settings.SPARK_APP_NAME)
        .master(settings.SPARK_MASTER)
        .config("spark.jars.packages", settings.MONGODB_SPARK_CONNECTOR)
        .config("spark.sql.shuffle.partitions", str(settings.SPARK_SHUFFLE_PARTITIONS))
        .config("spark.default.parallelism", str(settings.SPARK_DEFAULT_PARALLELISM))
        .config("spark.mongodb.write.connection.uri", settings.MONGODB_URI)
        .config("spark.mongodb.read.connection.uri", settings.MONGODB_URI)
        .config("spark.driver.memory", "6g")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel(settings.SPARK_LOG_LEVEL)
    return spark

def load_large_csv_to_raw(spark, path, run_id , collection_name=None):
    """ملاحظة: لا يوقف الـ Session — المسؤول عن الإيقاف هو main (try/finally)."""
    path = Path(path)
    collection_name = collection_name or settings.RAW_COLLECTION
    if not path.exists(): raise FileNotFoundError(f"الملف غير موجود: {path}")
    t0 = time.perf_counter()
    df = (spark.read.option("header", True)
          .option("encoding", "UTF-8")
          .option("multiLine", False)
          .option("quote", '"')
          .option("escape", '"')
          .schema(build_raw_schema()).csv(str(path))
          )
    partitions = df.rdd.getNumPartitions()
    df = df.persist()                      # تمريران: count + كتابة، دون إعادة قراءة
    record_count = df.count()
    rdd = df.rdd.zipWithIndex().map(lambda t: t[0] + (t[1] + 1,))   # source_row_number
    df2 = spark.createDataFrame(rdd, DATA_COLUMNS + ["source_row_number"])
    raw_df = (df2.withColumn("run_id", F.lit(run_id))
              .withColumn("source_file", F.lit(str(path)))
              .withColumn("ingested_at", F.current_timestamp().cast("string"))
              .withColumn("engine_used", F.lit("pyspark"))
              .withColumn("raw_record", F.to_json(F.struct(*DATA_COLUMNS))))
    (
    raw_df.write
    .format("mongodb")
    .mode("append")
    .option("spark.mongodb.write.connection.uri", settings.MONGODB_URI)
    .option("spark.mongodb.write.database", settings.MONGODB_DATABASE)
         .option("spark.mongodb.collection", collection_name)
    .save()
)
    df.unpersist()
    elapsed = round(time.perf_counter() - t0, 3)
    print(f"[spark] records={record_count} partitions={partitions} "
          f"elapsed={elapsed}s rate={record_count / elapsed:.0f}/s", flush=True)
    return {"records_loaded": record_count, "partitions": partitions,
            "seconds_elapsed": elapsed,
            "throughput_records_per_sec": round(record_count / elapsed, 2)}
    
def main():
    """CLI لأخذ لقطات Spark UI — يبقي الـ session مفتوحاً للتصوير."""
    import argparse
    ap = argparse.ArgumentParser("Spark Loader (for UI screenshots)")
    ap.add_argument("--input", required=True, help="مسار ملف CSV")
    ap.add_argument("--collection", default="spark_ui_demo",
                    help="اسم مجموعة MongoDB للكتابة")
    ap.add_argument("--pause", type=int, default=120,
                    help="ثواني لإبقاء Spark UI مفتوحاً (افتراضي: 120)")
    args = ap.parse_args()

    from pathlib import Path
    from config import settings
    from src.metrics import new_run_id

    run_id = new_run_id("spark_ui_demo")
    path = Path(args.input)

    print("=" * 70)
    print("SPARK UI DEMO — التقط لقطات من http://localhost:4040 الآن")
    print("=" * 70)
    print(f"الملف: {path}")
    print(f"المجموعة: {args.collection}")
    print(f"الـ pause: {args.pause} ثانية")
    print()

    spark = create_spark_session()
    try:
        result = load_large_csv_to_raw(spark, path, run_id, collection_name=args.collection)
        print()
        print(f"✅ اكتمل التحميل: {result['records_loaded']} سجل في {result['seconds_elapsed']}ث")
        print(f"⏳ Spark UI سيبقى مفتوحاً لـ {args.pause} ثانية...")
        print(f"📸 افتح http://localhost:4040 والتقط: Jobs / Stages / Tasks / Executors / Environment")
        print()
        import time
        time.sleep(args.pause)
    finally:
        spark.stop()
        print("🛑 تم إغلاق SparkSession")

if __name__ == "__main__":
    main()