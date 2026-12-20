# Rules vs XGBoost (2.10)

Held-out TEST days 29-42. Model `xgb-v1` trained on days 4-21, thresholds on days 22-28 (decline >= 0.924, step-up >= 0.761, #92). Costs: #62 + step-up stops 80% of fraud (#93), both **assumptions** (see the sensitivity table).

**Read with care.** (1) Not a clean A/B: rules v1's thresholds were set looking at all days, TEST included (#88), so its TEST numbers are partly in-sample, which flatters the rules; the model's thresholds come from VALID only. (2) The model has no review tier (#92), so `review_cases_per_day` = 0 by design. (3) rules + model = the stronger action of the two per txn, plus the rules' merchant alerts. (4) Synthetic data at 1.5% fraud: the model recovers the generator's injected patterns, and precision / false alarms per fraud would be ~10x worse at a real 0.1-0.2%. (5) One seed, 14 TEST days: per-pattern attack recall rests on ~40-50 attacks each, no confidence intervals.

Average precision on TEST: **0.636** (VALID: 0.630).
Skew check skipped: transactions.scored has no shadow scores (run score_stream.py with the model first).

## Headline

| metric | rules v1 | model | rules + model |
|---|---|---|---|
| intervention_rate | 0.011 | 0.023 | 0.027 |
| txn_recall | 0.407 | 0.694 | 0.717 |
| dollar_recall | 0.647 | 0.721 | 0.754 |
| decline_precision | 0.547 | 0.683 | 0.667 |
| step_up_fp_per_tp | 1.667 | 6.532 | 7.866 |
| review_cases_per_day | 6.500 | 0.000 | 4.714 |
| cost_total | 134,792 | 90,003 | 83,532 |
| cost_saved_share | 0.511 | 0.674 | 0.697 |
| meets_spec | yes | **no** | **no** |

## Total cost vs the step-up assumption (#93)

| assumption | rules v1 | model | rules + model |
|---|---|---|---|
| step-up stops 60% | 166,642 | 94,764 | 89,423 |
| step-up stops 80% | 134,792 | 90,003 | 83,532 |
| step-up stops 100% | 102,943 | 85,242 | 77,641 |

## Dollar recall per pattern

| pattern | rules v1 | model | rules + model |
|---|---|---|---|
| account_takeover | 0.000 | 0.000 | 0.000 |
| amount_spike | 0.951 | 0.929 | 0.953 |
| card_testing | 0.666 | 0.116 | 0.732 |
| impossible_travel | 0.285 | 0.295 | 0.295 |
| velocity_burst | 0.499 | 0.772 | 0.772 |

## Attack recall per pattern

| pattern | rules v1 | model | rules + model |
|---|---|---|---|
| account_takeover | 0.000 | 0.000 | 0.000 |
| amount_spike | 0.552 | 0.460 | 0.563 |
| card_testing | 0.793 | 1 | 1 |
| impossible_travel | 0.481 | 0.537 | 0.537 |
| velocity_burst | 1 | 1 | 1 |

## What the model uses (gain, top 10)

| feature | gain |
|---|---|
| card_probes_10m | 2,097 |
| card_probe_declines_10m | 1,090 |
| card_txns_10m | 857.446 |
| log_amount | 395.636 |
| travel_kmh | 370.197 |
| mcc_4111 | 339.173 |
| amount | 218.123 |
| is_declined | 211.175 |
| travel_gap_s | 193.162 |
| mcc_4511 | 190.050 |

