from pyspark.sql import SparkSession

# =========================
# CORRECT DELTA SESSION
# =========================
spark = SparkSession.builder \
    .appName("Convert_To_Delta") \
    .config("spark.jars.packages", "io.delta:delta-spark_2.12:3.2.0") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

# =========================
# READ OLD PARQUET DATA
# =========================
df = spark.read.parquet("delta/gold_predictions")

print("OLD DATA")
df.show(5)

# =========================
# WRITE AS DELTA
# =========================
df.write.format("delta").mode("overwrite") \
    .save("delta/gold_predictions_delta")

print("✅ CONVERTED TO DELTA SUCCESSFULLY")