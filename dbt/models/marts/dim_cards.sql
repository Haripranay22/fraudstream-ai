select
    card_id,
    any_value(customer_id)                                   as customer_id,
    min(event_time)                                          as first_seen,
    max(event_time)                                          as last_seen,
    count(*)                                                 as txns,
    sum(iff(status = 'declined', 1, 0)) / count(*)           as decline_rate
from {{ ref('stg_transactions') }}
group by card_id
