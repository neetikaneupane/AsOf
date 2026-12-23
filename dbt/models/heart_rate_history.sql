select
    reading_id, patient_id, measured_at, bpm, recorded_at,
    lead(recorded_at) over (partition by reading_id order by recorded_at) as superseded_at
from {{ source('raw', 'heart_rate') }}
