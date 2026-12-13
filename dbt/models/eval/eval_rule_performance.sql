-- Precision per reason code per day (#75): how often each rule's hits are fraud.
select
    t.event_date,
    r.value::string                               as reason,
    count(*)                                      as hits,
    sum(iff(t.is_fraud, 1, 0))                    as fraud_hits,
    sum(iff(t.is_fraud, 1, 0)) / count(*)         as precision
from {{ ref('eval_transactions') }} t,
     lateral flatten(input => t.reasons) r
group by 1, 2
