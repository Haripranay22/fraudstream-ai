-- transactions.scored (#83), first copy per txn_id: a re-sent copy has a later scored_at (#87).
select
    record:txn_id::string                   as txn_id,
    record:card_id::string                  as card_id,
    record:action::string                   as action,
    record:reasons::array                   as reasons,
    record:rules_version::string            as rules_version,
    record:model_score::float               as model_score,
    record:model_version::string            as model_version,
    record:baseline_source::string          as baseline_source,
    record:baseline_mean::float             as baseline_mean,
    record:amount_ratio::float              as amount_ratio,
    record:card_txns_10m::int               as card_txns_10m,
    record:card_probes_10m::int             as card_probes_10m,
    record:card_probe_declines_10m::int     as card_probe_declines_10m,
    record:travel_km::float                 as travel_km,
    record:travel_gap_s::float              as travel_gap_s,
    record:travel_kmh::float                as travel_kmh,
    {{ parse_ts('record:kafka_ts') }}       as raw_kafka_ts,
    {{ parse_ts('record:scored_at') }}      as scored_at,
    loaded_at
from {{ source('raw', 'kafka_scored') }}
where record:txn_id is not null
qualify row_number() over (partition by record:txn_id::string order by kafka_partition, kafka_offset) = 1
