-- Analyst case queue: every non-allow txn + every merchant card-testing alert (#85).
select
    a.alert_id, a.alert_type, a.entity_id, a.action, a.reasons, a.event_time,
    to_date(a.event_time) as event_date,
    a.txn_id, a.card_id, a.customer_id, a.merchant_id, a.amount,
    a.card_ids, a.distinct_cards, a.decline_share, a.rules_version, a.scored_at
from {{ ref('stg_alerts') }} a
