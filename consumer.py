import psycopg
from confluent_kafka import Consumer
from store import DSN, handle

consumer = Consumer({"bootstrap.servers": "localhost:9092", "group.id": "asof",
                     "auto.offset.reset": "earliest", "enable.auto.commit": False})
consumer.subscribe(["heart_rate"])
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
