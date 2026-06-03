from pyspark.sql import SparkSession
from pyspark.sql.functions import col, regexp_extract, to_timestamp, hour, dayofweek

from pyspark.ml.feature import StringIndexer, VectorAssembler
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml import Pipeline
from pyspark.ml.evaluation import MulticlassClassificationEvaluator

# -----------------------------
# 1. Spark Session
# -----------------------------
spark = SparkSession.builder \
    .appName("GitHub ML - FINAL") \
    .getOrCreate()

# -----------------------------
# 2. LOAD RAW LOG FILE
# -----------------------------
raw_df = spark.read.text("data/github/raw/github_logs_50k.log")

print("🔥 Raw Records:", raw_df.count())

# -----------------------------
# 3. EXTRACT DATA FROM LOGS
# Example:
# 2026-03-22T21:22:57Z PushEvent user=abc repo=xyz
# -----------------------------
df = raw_df.select(
    regexp_extract("value", r"^(\S+)", 1).alias("timestamp"),
    regexp_extract("value", r"\s(\w+Event)", 1).alias("event"),
    regexp_extract("value", r"user=([^\s]+)", 1).alias("user"),
    regexp_extract("value", r"repo=([^\s]+)", 1).alias("repo")
)

# -----------------------------
# 4. CLEANING
# -----------------------------
df = df.dropna()

df = df.withColumn("timestamp", to_timestamp("timestamp"))

df = df.withColumn("hour", hour("timestamp"))
df = df.withColumn("day", dayofweek("timestamp"))

df = df.select("event", "hour", "day")

df = df.dropna()

print("🔥 After cleaning:", df.count())
df.show(5, False)

# -----------------------------
# 5. REDUCE DATA (IMPORTANT)
# -----------------------------
df = df.sample(fraction=0.5, seed=42)

# -----------------------------
# 6. SPLIT DATA
# -----------------------------
train_df, test_df = df.randomSplit([0.8, 0.2], seed=42)

print("📊 Train:", train_df.count())
print("📊 Test:", test_df.count())

# -----------------------------
# 7. FEATURE PIPELINE
# -----------------------------
event_indexer = StringIndexer(
    inputCol="event",
    outputCol="label",
    handleInvalid="skip"
)

assembler = VectorAssembler(
    inputCols=["hour", "day"],   # ✅ only numeric features
    outputCol="features",
    handleInvalid="skip"
)

# -----------------------------
# 8. MODEL
# -----------------------------
rf = RandomForestClassifier(
    labelCol="label",
    featuresCol="features",
    numTrees=30,
    maxDepth=6
)

# -----------------------------
# 9. PIPELINE
# -----------------------------
pipeline = Pipeline(stages=[
    event_indexer,
    assembler,
    rf
])

# -----------------------------
# 10. TRAIN
# -----------------------------
model = pipeline.fit(train_df)

# -----------------------------
# 11. PREDICT
# -----------------------------
predictions = model.transform(test_df)

print("🔍 Predictions:")
predictions.select("event", "prediction").show(10)

# -----------------------------
# 12. EVALUATE
# -----------------------------
accuracy = MulticlassClassificationEvaluator(
    labelCol="label",
    predictionCol="prediction",
    metricName="accuracy"
).evaluate(predictions)

f1 = MulticlassClassificationEvaluator(
    labelCol="label",
    predictionCol="prediction",
    metricName="f1"
).evaluate(predictions)

print(f"\n🔥 Accuracy: {accuracy}")
print(f"🔥 F1 Score: {f1}")

# -----------------------------
# 13. SAVE MODEL
# -----------------------------
model.write().overwrite().save("models/github_rf_model_final")

print("\n✅ Model saved successfully!")

spark.stop()
