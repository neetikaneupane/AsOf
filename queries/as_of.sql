-- What did we know about patient p1 at time :as_of ?
select reading_id, measured_at, bpm
from analytics.heart_rate_history
where patient_id = 'p1'
  and recorded_at <= :'as_of'
  and (superseded_at is null or superseded_at > :'as_of')
order by measured_at;
