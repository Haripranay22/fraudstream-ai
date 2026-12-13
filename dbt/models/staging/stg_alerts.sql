-- alerts (#84, #85), first copy per alert_id.
select
    record:alert_id::string                 as alert_id,
    record:alert_type::string               as alert_type,
    record:entity_id::string                as entity_id,
    record:action::string                   as action,
    record:reasons::array                   as reasons,
    {{ parse_ts('record:event_time') }}     as event_time,
    record:txn_id::string                   as txn_id,
    record:card_id::string                  as card_id,
    record:customer_id::string              as customer_id,
    record:merchant_id::string              as merchant_id,
    record:amount::number(12, 2)            as amount,
    record:card_ids::array                  as card_ids,
    record:distinct_cards::int              as distinct_cards,
    record:decline_share::float             as decline_share,
    record:rules_version::string            as rules_version,
    {{ parse_ts('record:scored_at') }}      as scored_at,
    loaded_at
from {{ source('raw', 'kafka_alerts') }}
where record:alert_id is not null
qualify row_number() over (partition by record:alert_id::string order by kafka_partition, kafka_offset) = 1
