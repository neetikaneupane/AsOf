# AsOf

Point-in-time patient data: what did we know, and when? Synthetic data only.

## Run

Needs Docker and Python 3.12.

    docker compose up -d
    python3.12 -m venv .venv && source .venv/bin/activate
    pip install -r requirements.txt
    python producer.py
    python consumer.py          # Ctrl+C after 5 "stored offset" lines
    dbt build --project-dir dbt --profiles-dir dbt

## Ask the question

    for t in 15:00 16:30 18:00; do
      echo "as of $t"
      docker compose exec -T postgres psql -U asof -d asof \
        -v as_of="2026-12-15 $t+05:45" < queries/as_of.sql
    done

| As of | r1 (14:00) | r2 (14:30) |
|---|---|---|
| 15:00 | 72 | not known yet |
| 16:30 | 72 | 118 |
| 18:00 | 76 (corrected) | 118 |

The duplicate is ignored and the -5 bpm reading lands in `raw.quarantine`.

`recorded_at` is scripted in `events.py` so results are repeatable. A real
pipeline would stamp it once, at first ingestion, and keep it on replay.
