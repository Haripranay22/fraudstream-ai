-- Latest batch shadow score per txn (#113).
select txn_id, model_score, model_version, scored_at
from {{ source('raw', 'model_scores') }}
qualify row_number() over (partition by txn_id order by scored_at desc) = 1
