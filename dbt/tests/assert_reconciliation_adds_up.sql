-- Every raw txn is either scored or counted as not scored (#72): returns the days where that fails.
select event_date
from {{ ref('rpt_reconciliation') }}
where raw_txns <> scored_txns + not_scored_txns
