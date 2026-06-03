from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, from_unixtime, hour, dayofweek, when
from pyspark.sql.types import StructType, StructField, StringType

import os
import shutil
import zipfile

# -----------------------------
# 1. Spark Session
# -----------------------------
spark = SparkSession.builder \
    .appName("FULL PIPELINE FINAL FIXED") \
    .getOrCreate()

print("🚀 Starting Full Pipeline...")

# -----------------------------
# 2. CLEAN OLD DATA
# -----------------------------
paths = [
    "data/github/silver",
    "data/github/gold",
    "data/github/gold_with_predictions"
]

for path in paths:
    if os.path.exists(path):
        shutil.rmtree(path)

print("🧹 Old data cleared")

# -----------------------------
# 3. LOAD BRONZE
# -----------------------------
df = spark.read.format("delta").load("data/github/bronze")

# -----------------------------
# 4. DEFINE SCHEMA
# -----------------------------
schema = StructType([
    StructField("event", StringType()),
    StructField("user", StringType()),
    StructField("repo", StringType()),
    StructField("timestamp", StringType())
])

# -----------------------------
# 5. SILVER (FIX JSON)
# -----------------------------
silver = df.select(
    from_json(col("raw_data"), schema).alias("data")
).select("data.*")

# 🔥 FIX TIMESTAMP (EPOCH → REAL TIME)
silver = silver.withColumn(
    "timestamp",
    from_unixtime(col("timestamp").cast("double"))
)

print("✅ Silver created")

silver.write.format("delta") \
    .mode("overwrite") \
    .save("data/github/silver")

# -----------------------------
# 6. GOLD (FEATURE ENGINEERING)
# -----------------------------
gold = silver.withColumn("hour", hour("timestamp")) \
             .withColumn("day_of_week", dayofweek("timestamp"))

print("🔥 Gold created")

gold.write.format("delta") \
    .mode("overwrite") \
    .save("data/github/gold")

# -----------------------------
# 7. PREDICTION (LIGHT ML)
# -----------------------------
gold_pred = gold.withColumn(
    "prediction",
    when(col("event") == "PushEvent", 1)
    .when(col("event") == "PullRequestEvent", 2)
    .otherwise(0)
)

print("🤖 Prediction added")

gold_pred.write.format("delta") \
    .mode("overwrite") \
    .save("data/github/gold_with_predictions")

# -----------------------------
# 8. VERIFY
# -----------------------------
print("📊 Final Data Preview:")
gold_pred.show(5, False)

# -----------------------------
# 9. ZIP OUTPUT
# -----------------------------
zip_path = "github_gold_final.zip"
folder_path = "data/github/gold_with_predictions"

with zipfile.ZipFile(zip_path, 'w', zipfile.ZIP_DEFLATED) as zipf:
    for root, dirs, files in os.walk(folder_path):
        for file in files:
            file_path = os.path.join(root, file)
            zipf.write(file_path)

print(f"📦 Zipped at: {zip_path}")

# -----------------------------
# DONE
# -----------------------------
print("🔥 FULL PIPELINE COMPLETED SUCCESSFULLY")

spark.stop()
