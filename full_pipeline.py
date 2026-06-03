from kafka import KafkaProducer
import pandas as pd
import json
import time

df = pd.read_csv("/Users/akshansingh/Desktop/untitled folder/Akshan_ecommerce/data/ecommerce_data_10k.csv")

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

topic = "akshan_ecommerce"

print("Sending data...")

for _, row in df.iterrows():
    data = row.to_dict()

    # CLEAN NaN
    data = {k: (None if pd.isna(v) else v) for k, v in data.items()}

    # FORCE STRING SAFE FORMAT
    for k in data:
        data[k] = str(data[k]) if data[k] is not None else ""

    producer.send(topic, value=data)
    print("Sent:", data)

    time.sleep(0.05)

producer.flush()
producer.close()

print("DONE ✔")