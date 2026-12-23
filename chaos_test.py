"""Kill the consumer mid-stream, restart it, and check the database against the truth."""
import json
import os
import random
import subprocess
import sys
import time
import uuid
from datetime import datetime, timedelta

import psycopg
from confluent_kafka import Producer

from store import DSN

N = 3000
BOOTSTRAP = os.getenv("BOOTSTRAP", "localhost:9092")
run = "chaos-" + uuid.uuid4().hex[:8]
random.seed(7)
start = datetime.fromisoformat("2026-12-15T00:00:00+05:45")

events, truth, bad = [], set(), 0
for i in range(N):
    measured = start + timedelta(seconds=i)
    versions = [(timedelta(minutes=1), random.randint(55, 140))]
    if i % 10 == 0:  # correction
        versions.append((timedelta(hours=3), random.randint(55, 140)))
    for delay, bpm in versions:
        recorded = measured + delay
        e = {"reading_id": f"{run}-{i}", "patient_id": run,
             "measured_at": measured.isoformat(),
             "recorded_at": recorded.isoformat(), "bpm": bpm}
        events.append(e)
        truth.add((e["reading_id"], recorded, bpm))
    if i % 25 == 0:  # duplicate
        events.append(events[-1])
    if i % 100 == 0:  # broken
        events.append({**events[-1], "bpm": -1, "reading_id": f"{run}-bad-{i}"})
        bad += 1
random.shuffle(events)  # late and out-of-order arrival

producer = Producer({"bootstrap.servers": BOOTSTRAP})
for e in events:
    producer.produce(run, value=json.dumps(e))
    producer.poll(0)
if producer.flush(30):
    raise SystemExit("could not deliver events; is Kafka up?")

def start_consumer():
    env = {**os.environ, "TOPIC": run, "GROUP": run}
    return subprocess.Popen([sys.executable, "consumer.py"], env=env,
                            stdout=subprocess.DEVNULL)

def counts(db):
    return db.execute(
        "SELECT (SELECT count(*) FROM raw.heart_rate WHERE patient_id = %s),"
        " (SELECT count(*) FROM raw.quarantine WHERE payload LIKE %s)",
        (run, f"%{run}%")).fetchone()

def wait_for(db, proc, done, timeout=120):
    end = time.time() + timeout
    while not done(counts(db)):
        if proc.poll() is not None:
            raise SystemExit("FAIL: consumer exited early")
        if time.time() > end:
            raise SystemExit(f"FAIL: timed out at {counts(db)}")
        time.sleep(0.02)

with psycopg.connect(DSN, autocommit=True) as db:
    proc = start_consumer()
    try:
        wait_for(db, proc, lambda c: c[0] >= len(truth) // 2)
        proc.kill()  # no cleanup, like a crash
        proc.wait()
        stored = counts(db)[0]
        print(f"killed consumer after {stored} of {len(truth)} rows")
        if stored >= len(truth):
            raise SystemExit("INCONCLUSIVE: it finished before the kill; raise N")
        proc = start_consumer()
        wait_for(db, proc, lambda c: c == (len(truth), bad))
    finally:
        proc.kill()

    got = set(db.execute(
        "SELECT reading_id, recorded_at, bpm FROM raw.heart_rate WHERE patient_id = %s",
        (run,)).fetchall())
    missing, wrong = truth - got, got - truth
    print(f"rows {len(got)}, quarantined {bad}, missing {len(missing)}, unexpected {len(wrong)}")
    print("PASS" if not missing and not wrong else "FAIL")
    sys.exit(bool(missing or wrong))
