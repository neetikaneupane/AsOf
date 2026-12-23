"""Scripted synthetic events. recorded_at is simulated arrival time."""

def reading(reading_id, measured, recorded, bpm):
    return {"reading_id": reading_id, "patient_id": "p1",
            "measured_at": f"2026-12-15T{measured}:00+05:45",
            "recorded_at": f"2026-12-15T{recorded}:00+05:45", "bpm": bpm}

EVENTS = [
    reading("r1", "14:00", "14:01", 72),
    reading("r2", "14:30", "16:00", 118),  # late arrival
    reading("r1", "14:00", "17:00", 76),   # correction
    reading("r1", "14:00", "14:01", 72),   # duplicate
    reading("r3", "14:45", "14:46", -5),   # broken
]
