-- Daily raw vs scored (#72): every raw txn is scored, or listed as missing for the batch backfill (3.05).
select
    event_date,
    count(*)                                  as raw_txns,
    sum(iff(is_scored, 1, 0))                 as scored_txns,
    sum(iff(is_scored, 0, 1))                 as not_scored_txns,
    sum(iff(action <> 'allow', 1, 0))         as interventions,
    median(decision_latency_s)                as median_latency_s   -- Kafka-in -> scored_at; a bulk/backfill load measures backlog, not speed
from {{ ref('fct_transactions') }}
group by event_date
