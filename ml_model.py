from kafka import KafkaProducer
import json
import pandas as pd
import time

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda x: json.dumps(x).encode('utf-8')
)

df = pd.read_csv("city_temperature.csv")

for _, row in df.sample(5000).iterrows():
    data = {
        "city": str(row["City"]),
        "temperature": float(row["AvgTemperature"]),
        "year": int(row["Year"]),
        "month": int(row["Month"]),
        "day": int(row["Day"]),
        "country": str(row["Country"])
    }

    producer.send("weather-data", value=data)
    print("Sent:", data["city"], data["temperature"])
    time.sleep(0.01)
