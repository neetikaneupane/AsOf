import os
import psycopg
from confluent_kafka import Consumer
from store import DSN, handle

TOPIC = os.getenv("TOPIC", "heart_rate")

consumer = Consumer({"bootstrap.servers": os.getenv("BOOTSTRAP", "localhost:9092"),
                     "group.id": os.getenv("GROUP", "asof"),
                     "session.timeout.ms": 6000,  # notice a dead consumer quickly
                     "auto.offset.reset": "earliest", "enable.auto.commit": False})
consumer.subscribe([TOPIC])
print("consuming, Ctrl+C to stop")
try:
    with psycopg.connect(DSN) as conn:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                print(msg.error())
                continue
            handle(conn, msg.value().decode("utf-8", errors="replace"))
            consumer.commit(msg)  # only after the database commit
            print("stored offset", msg.offset())
except KeyboardInterrupt:
    pass
finally:
    consumer.close()
