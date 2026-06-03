from pyspark.sql import SparkSession
from pyspark.sql.functions import regexp_extract, to_timestamp, hour, dayofweek
from pyspark.ml import PipelineModel
from pyspark.ml.evaluation import MulticlassClassificationEvaluator

spark = SparkSession.builder.getOrCreate()

# Load data
raw_df = spark.read.text("data/github/raw/github_logs_50k.log")

df = raw_df.select(
    regexp_extract("value", r"^(\S+)", 1).alias("timestamp"),
    regexp_extract("value", r"\s(\w+Event)", 1).alias("event"),
    regexp_extract("value", r"user=([^\s]+)", 1).alias("user"),
    regexp_extract("value", r"repo=([^\s]+)", 1).alias("repo")
)

df = df.dropna()
df = df.withColumn("timestamp", to_timestamp("timestamp"))
df = df.withColumn("hour", hour("timestamp"))
df = df.withColumn("day", dayofweek("timestamp"))

df = df.select("event", "hour", "day")

# Load model
model = PipelineModel.load("models/github_rf_model_final")

# Predict
predictions = model.transform(df)

# Evaluate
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

print("🔥 Accuracy:", accuracy)
print("🔥 F1 Score:", f1)
