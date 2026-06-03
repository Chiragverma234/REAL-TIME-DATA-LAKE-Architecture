import pandas as pd
import numpy as np

from sklearn.model_selection import train_test_split
from sklearn.ensemble import RandomForestRegressor
from sklearn.preprocessing import LabelEncoder
from sklearn.metrics import mean_squared_error, mean_absolute_error, r2_score
import joblib

# =========================
# LOAD GOLD DATA
# =========================
df = pd.read_parquet("delta/gold_country")

print("🚀 DATA LOADED")
print(df.head())

# =========================
# FEATURE ENGINEERING
# =========================

# Encode categorical feature
le = LabelEncoder()
df["Country_encoded"] = le.fit_transform(df["Country"])

# Better feature
df["Avg_Order_Value"] = df["Total_Sales"] / df["Order_Count"]

# =========================
# FEATURES & TARGET
# =========================
X = df[[
    "Country_encoded",
    "Order_Count",
    "Avg_Order_Value"
]]

y = df["Total_Sales"]

# =========================
# TRAIN TEST SPLIT
# =========================
X_train, X_test, y_train, y_test = train_test_split(
    X, y, test_size=0.2, random_state=42
)

# =========================
# MODEL
# =========================
model = RandomForestRegressor(
    n_estimators=200,
    random_state=42,
    max_depth=10
)

model.fit(X_train, y_train)

# =========================
# PREDICTION
# =========================
y_pred = model.predict(X_test)

# =========================
# METRICS (ACCURACY STYLE)
# =========================

mse = mean_squared_error(y_test, y_pred)
rmse = np.sqrt(mse)
mae = mean_absolute_error(y_test, y_pred)
r2 = r2_score(y_test, y_pred)

print("\n✅ MODEL TRAINED SUCCESSFULLY")

print("\n📊 MODEL PERFORMANCE METRICS")
print("MSE :", mse)
print("RMSE:", rmse)
print("MAE :", mae)
print("R2 Score (Accuracy-like):", r2)

# =========================
# SAVE MODEL
# =========================
joblib.dump(model, "sales_model.pkl")
joblib.dump(le, "country_encoder.pkl")

print("\n💾 MODEL SAVED")
print("💾 ENCODER SAVED")