from pyspark.sql import SparkSession


CONNECTOR = "org.mongodb.spark:mongo-spark-connector_2.12:10.7.0"

spark = (
    SparkSession.builder
    .appName("MongoDBConnectorTest")
    .master("local[2]")
    .config(
        "spark.mongodb.write.connection.uri",
        "mongodb://localhost:27017/midterm_data_pipeline.test_connector"
    )
    .config(
        "spark.jars.packages",
        CONNECTOR
    )
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

print("=" * 60)
print("SPARK + MONGODB CONNECTOR TEST")
print("=" * 60)

print("Spark version:", spark.version)

data = [
    ("TEST-001", "Spark Connector"),
    ("TEST-002", "MongoDB"),
]

df = spark.createDataFrame(
    data,
    ["test_id", "message"]
)

print("DataFrame:")
df.show()

print("Writing test data to MongoDB...")

(
    df.write
    .format("mongodb")
    .mode("overwrite")
    .option(
        "database",
        "midterm_data_pipeline"
    )
    .option(
        "collection",
        "test_connector"
    )
    .save()
)

print("MongoDB write: SUCCESS")

spark.stop()

print("=" * 60)
print("CONNECTOR TEST COMPLETED")
print("=" * 60)