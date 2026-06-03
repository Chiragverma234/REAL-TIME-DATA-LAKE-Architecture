from pyspark.sql import SparkSession
from pyspark.sql.functions import col, split, regexp_extract, to_timestamp, hour, dayofweek
from pyspark.sql.types import StructType, StringType

# ==============================
# 1. Spark Session with Delta
# ==============================
spark = SparkSession.builder \
    .appName("GitHub Kafka Streaming") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# ==============================
# 2. Read from Kafka
# ==============================
df_kafka = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "github-topic") \
    .option("startingOffsets", "latest") \
    .load()

# Convert value to string
df_raw = df_kafka.selectExpr("CAST(value AS STRING)")

# ==============================
# 3. BRONZE LAYER (Raw Data)
# ==============================
df_bronze = df_raw.withColumnRenamed("value", "raw_data")

bronze_query = df_bronze.writeStream \
    .format("delta") \
    .outputMode("append") \
    .option("path", "data/github/bronze") \
    .option("checkpointLocation", "data/github/checkpoint/bronze") \
    .trigger(processingTime='10 seconds') \
    .start()

# ==============================
# 4. SILVER LAYER (Clean Data)
# ==============================

# Example input:
# 2026-04-15 16:29:45.518709 PushEvent user=user1 repo=repo2

df_silver = df_bronze.withColumn("timestamp", split(col("raw_data"), " ").getItem(0)) \
    .withColumn("event", split(col("raw_data"), " ").getItem(2)) \
    .withColumn("user", regexp_extract(col("raw_data"), r"user=([^ ]+)", 1)) \
    .withColumn("repo", regexp_extract(col("raw_data"), r"repo=([^ ]+)", 1)) \
    .drop("raw_data")

silver_query = df_silver.writeStream \
    .format("delta") \
    .outputMode("append") \
    .option("path", "data/github/silver") \
    .option("checkpointLocation", "data/github/checkpoint/silver") \
    .trigger(processingTime='10 seconds') \
    .start()

# ==============================
# 5. GOLD LAYER (Feature Engineering)
# ==============================

df_gold = df_silver \
    .withColumn("timestamp", to_timestamp(col("timestamp"))) \
    .withColumn("hour", hour(col("timestamp"))) \
    .withColumn("day_of_week", dayofweek(col("timestamp")))

gold_query = df_gold.writeStream \
    .format("delta") \
    .outputMode("append") \
    .option("path", "data/github/gold") \
    .option("checkpointLocation", "data/github/checkpoint/gold") \
    .trigger(processingTime='10 seconds') \
    .start()

# ==============================
# 6. Console Output (Debug)
# ==============================

debug_query = df_gold.writeStream \
    .outputMode("append") \
    .format("console") \
    .option("truncate", False) \
    .start()

# ==============================
# 7. Await termination
# ==============================

spark.streams.awaitAnyTermination()
