-- Daily KPIs against the operating spec (#62) with the step-up assumption (#93), same rules as
-- evaluation/metrics.py. The explainer (Stage 5) may quote these numbers.
with t as (select * from {{ ref('eval_transactions') }}),
per_txn as (
    select
        event_date, amount, is_fraud, action, intervened,
        -- fraud loss that gets through: all of it if missed, (1 - stop rate) if stepped up, none if declined/reviewed
        iff(is_fraud,
            (amount + {{ var('cost_missed_ops') }}) *
              case when not intervened then 1
                   when action = 'step_up' then 1 - {{ var('step_up_stop_rate') }}
                   else 0 end,
            0)                                                               as fraud_cost,
        iff(not is_fraud and action = 'decline', {{ var('cost_false_decline') }}, 0)
          + iff(not is_fraud and action = 'step_up', {{ var('cost_false_step_up') }}, 0)  as friction_cost,
        iff(action = 'review', {{ var('cost_review_case') }}, 0)               as review_cost
    from t
)
select
    event_date,
    count(*)                                                     as txns,
    sum(iff(intervened, 1, 0)) / count(*)                        as intervention_rate,
    sum(iff(is_fraud, 1, 0))                                     as fraud_txns,
    sum(iff(is_fraud and intervened, 1, 0))
      / nullif(sum(iff(is_fraud, 1, 0)), 0)                      as txn_recall,
    sum(iff(is_fraud and intervened, amount, 0))
      / nullif(sum(iff(is_fraud, amount, 0)), 0)                 as dollar_recall,
    sum(iff(action = 'decline' and is_fraud, 1, 0))
      / nullif(sum(iff(action = 'decline', 1, 0)), 0)            as decline_precision,
    sum(fraud_cost)                                              as fraud_cost,
    sum(friction_cost)                                           as friction_cost,
    sum(review_cost)                                             as review_cost,
    sum(fraud_cost + friction_cost + review_cost)                as total_cost
from per_txn
group by event_date
