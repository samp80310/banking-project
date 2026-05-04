



















from kafka import KafkaProducer
import json
import time
import random

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

while True:
    data = {
        "account_id": random.randint(1000, 9999),
        "amount": random.randint(30000, 60000),  # force fraud
        "type": random.choice(["debit", "credit"]),
        "location": random.choice(["India", "US", "UK", "UAE"]),
        "timestamp": time.time()
    }

    producer.send('bank-transactions', value=data)
    print(data)
    time.sleep(1)


