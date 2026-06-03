from pyspark.sql import SparkSession
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import RandomForestRegressor
from pyspark.ml.evaluation import RegressionEvaluator

spark = SparkSession.builder.appName("WeatherML").getOrCreate()

# =========================
# LOAD GOLD DATA
# =========================
df = spark.read.parquet("/home/vcvz/weather_output/gold")

df = df.dropna()

# =========================
# FEATURES
# =========================
assembler = VectorAssembler(
    inputCols=["max_temp", "min_temp", "records", "hot_days", "cold_days"],
    outputCol="features"
)

data = assembler.transform(df)

# =========================
# TRAIN / TEST SPLIT
# =========================
train, test = data.randomSplit([0.8, 0.2], seed=42)

# =========================
# MODEL
# =========================
rf = RandomForestRegressor(
    featuresCol="features",
    labelCol="avg_temp",
    numTrees=50,
    maxDepth=8
)

model = rf.fit(train)

# =========================
# PREDICTIONS
# =========================
predictions = model.transform(test)

# =========================
# EVALUATION
# =========================
evaluator = RegressionEvaluator(
    labelCol="avg_temp",
    predictionCol="prediction",
    metricName="rmse"
)

rmse = evaluator.evaluate(predictions)
print("🔥 RMSE:", rmse)

# =========================
# SHOW RESULTS
# =========================
predictions.select(
    "country",
    "city",
    "year_month",
    "avg_temp",
    "prediction"
).show(10, False)

# =========================
# SAVE OUTPUT
# =========================
predictions.write.mode("overwrite").parquet(
    "/home/vcvz/weather_output/gold_predictions"
)
