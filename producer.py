import json
from confluent_kafka import Producer
from events import EVENTS

producer = Producer({"bootstrap.servers": "localhost:9092"})

def check(err, msg):
    if err:
        raise RuntimeError(f"delivery failed: {err}")

for e in EVENTS:
    producer.produce("heart_rate", key=e["patient_id"], value=json.dumps(e), callback=check)
if producer.flush(10):
    raise SystemExit("some events were not delivered; is Kafka up?")
print(f"sent {len(EVENTS)} events")
