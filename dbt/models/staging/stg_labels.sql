-- fraud.labels, first copy per txn_id. Evaluation only: models in MARTS must never select from this (#2).
select
    record:txn_id::string                 as txn_id,
    record:fraud_pattern::string          as fraud_pattern,
    record:attack_id::string              as attack_id,
    record:attack_seq::int                as attack_seq,
    {{ parse_ts('record:label_time') }}   as label_time,
    loaded_at
from {{ source('raw', 'kafka_labels') }}
where record:txn_id is not null
qualify row_number() over (partition by record:txn_id::string order by kafka_partition, kafka_offset) = 1
