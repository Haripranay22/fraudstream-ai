select
    merchant_id,
    any_value(mcc)                                           as mcc,
    mode(channel)                                            as main_channel,
    count(*)                                                 as txns,
    count(distinct card_id)                                  as cards,
    sum(iff(status = 'declined', 1, 0)) / count(*)           as decline_rate
from {{ ref('stg_transactions') }}
group by merchant_id
