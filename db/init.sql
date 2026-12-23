CREATE SCHEMA raw;

-- Append-only: a correction is a new row, never an UPDATE.
CREATE TABLE raw.heart_rate (
    reading_id  text        NOT NULL,
    patient_id  text        NOT NULL,
    measured_at timestamptz NOT NULL,  -- when it happened
    recorded_at timestamptz NOT NULL,  -- when we learned it
    bpm         integer     NOT NULL,
    PRIMARY KEY (reading_id, recorded_at)  -- makes replays harmless
);

CREATE TABLE raw.quarantine (
    payload text PRIMARY KEY,
    reason  text NOT NULL
);
