-- Typed transactions.raw, first copy per txn_id (at-least-once producer, #47). Invalid messages go to
-- stg_transactions_invalid instead (same rule as Spark ingest's quarantine, #68), so nothing is silently lost.
with src as (
    select * from {{ source('raw', 'kafka_transactions') }}
    where record is not null and record:txn_id is not null
),
first_copy as (
    select * from src
    qualify row_number() over (partition by record:txn_id::string order by kafka_partition, kafka_offset) = 1
)
select
    record:txn_id::string                  as txn_id,
    record:card_id::string                 as card_id,
    record:customer_id::string             as customer_id,
    record:merchant_id::string             as merchant_id,
    record:mcc::string                     as mcc,
    record:amount::number(12, 2)           as amount,
    record:currency::string                as currency,
    record:channel::string                 as channel,
    record:lat::float                      as lat,
    record:lon::float                      as lon,
    record:status::string                  as status,
    {{ parse_ts('record:event_time') }}    as event_time,
    kafka_key,
    kafka_partition,
    kafka_offset,
    kafka_ts,
    loaded_at
from first_copy
