-- fct_transactions + its label. EVAL only (#2): never read by scoring or by MARTS.
-- caught = any action but allow. Merchant alerts (CARD_TEST_MERCHANT) are NOT counted as catches anywhere in EVAL:
-- they flag a merchant, not a txn, so card-testing recall here is a floor.
select
    f.*,
    l.fraud_pattern,
    l.attack_id,
    l.label_time,
    l.txn_id is not null                                    as is_fraud,
    coalesce(f.action, 'missing') not in ('allow', 'missing') as intervened
from {{ ref('fct_transactions') }} f
left join {{ ref('stg_labels') }} l using (txn_id)
