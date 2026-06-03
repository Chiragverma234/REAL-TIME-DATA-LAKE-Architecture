import pandas as pd

print(" LOADING PREDICTIONS...")

df = pd.read_parquet("delta/gold_predictions")

print("\n DATA:")
print(df.head(250))

print("\n SHAPE:")
print(df.shape)

print("\n COLUMNS:")
print(df.columns)