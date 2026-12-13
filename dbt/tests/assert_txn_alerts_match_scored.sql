-- Every txn alert agrees with its scored txn (same check as tests/scored_check.py, #87).
select a.alert_id
from {{ ref('fct_alerts') }} a
left join {{ ref('fct_transactions') }} f on a.txn_id = f.txn_id
where a.alert_type = 'txn'
  and (f.txn_id is null or f.action is distinct from a.action or f.card_id is distinct from a.card_id)
