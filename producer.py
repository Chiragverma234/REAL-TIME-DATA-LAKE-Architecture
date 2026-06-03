import pandas as pd
import joblib

# =========================
# LOAD GOLD DATA
# =========================
df = pd.read_parquet("delta/gold_country")

print("🚀 GOLD DATA LOADED")
print(df.head())

# =========================
# LOAD MODEL + ENCODER
# =========================
model = joblib.load("sales_model.pkl")
le = joblib.load("country_encoder.pkl")

print("✅ MODEL LOADED")

# =========================
# FEATURE ENGINEERING (SAME AS TRAINING)
# =========================
df["Country_encoded"] = le.transform(df["Country"])
df["Avg_Order_Value"] = df["Total_Sales"] / df["Order_Count"]

# =========================
# PREDICTION
# =========================
X = df[[
    "Country_encoded",
    "Order_Count",
    "Avg_Order_Value"
]]

df["Predicted_Sales"] = model.predict(X)

print("\n📊 PREDICTIONS GENERATED")
print(df.head())

# =========================
# SAVE NEW GOLD TABLE
# =========================
df.to_parquet("delta/gold_predictions", index=False)

print("\n💾 NEW GOLD CREATED: delta/gold_predictions")