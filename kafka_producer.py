from kafka import KafkaProducer
import json
import time
import random

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

events = ["CreateEvent", "PushEvent", "PullRequestEvent"]
users = ["user1", "user2", "user3", "user4"]
repos = ["repo1", "repo2", "repo3"]

for i in range(10000):
    data = {
        "event": random.choice(events),
        "user": random.choice(users),
        "repo": random.choice(repos),
        "timestamp": str(time.time())
    }

    producer.send("github-topic", data)

    if i % 100 == 0:
        print(f"Sent {i} records...")

    time.sleep(0.01)

producer.flush()
print("Finished sending")
