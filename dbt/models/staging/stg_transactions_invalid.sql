-- Raw messages that can't be a transaction: not JSON, or no txn_id. Kept with their Kafka coordinates.
select
    case when record is null then 'not_json' else 'missing_txn_id' end as error,
    record_text,
    record,
    kafka_key,
    kafka_partition,
    kafka_offset,
    loaded_at
from {{ source('raw', 'kafka_transactions') }}
where record is null or record:txn_id is null
