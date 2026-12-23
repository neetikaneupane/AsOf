import json
from datetime import datetime
import psycopg

DSN = "postgresql://asof:asof@localhost:5433/asof"
FIELDS = ("reading_id", "patient_id", "measured_at", "recorded_at", "bpm")

def validate(e):
    for f in FIELDS:
        if f not in e:
            raise ValueError(f"missing {f}")
    for f in ("measured_at", "recorded_at"):
        if datetime.fromisoformat(e[f]).tzinfo is None:
            raise ValueError(f"{f} has no timezone")
    if type(e["bpm"]) is not int or not 20 <= e["bpm"] <= 300:
        raise ValueError("bpm out of range")

def handle(conn, payload):
    try:
        e = json.loads(payload)
        validate(e)
    except (ValueError, TypeError) as err:
        conn.execute("INSERT INTO raw.quarantine VALUES (%s, %s) ON CONFLICT DO NOTHING",
                     (payload, str(err)))
    else:
        conn.execute("INSERT INTO raw.heart_rate VALUES (%s, %s, %s, %s, %s) ON CONFLICT DO NOTHING",
                     [e[f] for f in FIELDS])
    conn.commit()
