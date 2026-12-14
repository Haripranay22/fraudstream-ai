-- One row per transaction with its decision. Transactions Spark never scored (too late / quarantined, #66, #72)
-- stay here with is_scored = false: the reconciliation and the 3.05 backfill start from them.
select
    t.txn_id, t.card_id, t.customer_id, t.merchant_id, t.mcc, t.amount, t.currency, t.channel,
    t.lat, t.lon, t.status, t.event_time,
    to_date(t.event_time)                       as event_date,
    s.txn_id is not null                        as is_scored,
    s.action, s.reasons, s.rules_version,
    coalesce(s.model_score, m.model_score)      as model_score,     -- stream shadow score, else batch (#113)
    coalesce(s.model_version, m.model_version)  as model_version,
    s.baseline_source, s.baseline_mean, s.amount_ratio,
    s.card_txns_10m, s.card_probes_10m, s.card_probe_declines_10m,
    s.travel_km, s.travel_gap_s, s.travel_kmh,
    t.kafka_ts                                  as raw_kafka_ts,
    s.scored_at,
    datediff('millisecond', t.kafka_ts, s.scored_at) / 1000.0 as decision_latency_s   -- #96 definition
from {{ ref('stg_transactions') }} t
left join {{ ref('stg_scored') }} s using (txn_id)
left join {{ ref('stg_model_scores') }} m using (txn_id)
