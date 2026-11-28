# Rules vs XGBoost (2.10)

Held-out TEST days 29-42. Model `xgb-v1` trained on days 4-21, thresholds on days 22-28 (decline >= 0.931, step-up >= 0.764, #92). Costs: #62 + step-up stops 80% of fraud (#93). Synthetic data: the model learns this generator's patterns.

Average precision on TEST: **0.801** (VALID: 0.842).
Stream shadow score vs offline prediction: max |difference| = 0.00e+00 (train/serve skew check).

## Headline

| metric | rules v1 | model | rules + model |
|---|---|---|---|
| intervention_rate | 0.010 | 0.029 | 0.031 |
| txn_recall | 0.553 | 0.841 | 0.891 |
| dollar_recall | 0.643 | 0.895 | 0.909 |
| decline_precision | 0.894 | 0.746 | 0.744 |
| step_up_fp_per_tp | 1.009 | 5.710 | 5.856 |
| review_cases_per_day | 6.786 | 0.000 | 3.357 |
| cost_total | 158,585 | 47,766 | 43,890 |
| cost_saved_share | 0.528 | 0.858 | 0.869 |
| meets_spec | yes | **no** | **no** |

## Dollar recall per pattern

| pattern | rules v1 | model | rules + model |
|---|---|---|---|
| amount_spike | 0.847 | 0.999 | 1 |
| card_testing | 0.432 | 0.280 | 0.589 |
| impossible_travel | 0.601 | 0.649 | 0.649 |
| velocity_burst | 0.443 | 0.850 | 0.850 |

## Attack recall per pattern

| pattern | rules v1 | model | rules + model |
|---|---|---|---|
| amount_spike | 0.808 | 0.942 | 1 |
| card_testing | 0.857 | 1 | 1 |
| impossible_travel | 0.854 | 0.976 | 0.976 |
| velocity_burst | 1 | 1 | 1 |

## What the model uses (gain, top 10)

| feature | gain |
|---|---|
| card_probes_10m | 2,949 |
| card_txns_10m | 1,409 |
| log_amount | 785.988 |
| card_probe_declines_10m | 721.952 |
| mcc_4111 | 577.126 |
| travel_kmh | 514.693 |
| mcc_5732 | 430.187 |
| mcc_5815 | 429.422 |
| mcc_5411 | 404.255 |
| amount_ratio | 371.946 |

