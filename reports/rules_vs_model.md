# Rules vs XGBoost (2.10)

> **Pre-#116 data.** Measured before the harder data (look-alikes, account takeover, label noise). Regenerate after a full re-run.

Held-out TEST days 29-42. Model `xgb-v1` trained on days 4-21, thresholds on days 22-28 (decline >= 0.927, step-up >= 0.750, #92). Costs: #62 + step-up stops 80% of fraud (#93), both **assumptions** (see the sensitivity table).

**Read with care.** (1) Not a clean A/B: rules v1's thresholds were set looking at all days, TEST included (#88), so its TEST numbers are partly in-sample, which flatters the rules; the model's thresholds come from VALID only. (2) The model has no review tier (#92), so `review_cases_per_day` = 0 by design. (3) rules + model = the stronger action of the two per txn, plus the rules' merchant alerts. (4) Synthetic data at 1.5% fraud: the model recovers the generator's injected patterns, and precision / false alarms per fraud would be ~10x worse at a real 0.1-0.2%. (5) One seed, 14 TEST days: per-pattern attack recall rests on ~40-50 attacks each, no confidence intervals.

Average precision on TEST: **0.801** (VALID: 0.841).
Stream shadow score vs offline prediction: max |difference| = 0.00e+00. This proves the stream and training compute the same features (no code skew); it says nothing about leakage.

## Headline

| metric | rules v1 | model | rules + model |
|---|---|---|---|
| intervention_rate | 0.010 | 0.029 | 0.031 |
| txn_recall | 0.553 | 0.839 | 0.891 |
| dollar_recall | 0.643 | 0.886 | 0.899 |
| decline_precision | 0.894 | 0.738 | 0.736 |
| step_up_fp_per_tp | 1.009 | 6.062 | 6.290 |
| review_cases_per_day | 6.786 | 0.000 | 3.500 |
| cost_total | 158,585 | 51,312 | 47,496 |
| cost_saved_share | 0.528 | 0.847 | 0.859 |
| meets_spec | yes | **no** | **no** |

## Total cost vs the step-up assumption (#93)

| assumption | rules v1 | model | rules + model |
|---|---|---|---|
| step-up stops 60% | 194,496 | 54,940 | 51,869 |
| step-up stops 80% | 158,585 | 51,312 | 47,496 |
| step-up stops 100% | 122,675 | 47,685 | 43,123 |

## Dollar recall per pattern

| pattern | rules v1 | model | rules + model |
|---|---|---|---|
| amount_spike | 0.847 | 0.978 | 0.979 |
| card_testing | 0.432 | 0.285 | 0.589 |
| impossible_travel | 0.601 | 0.657 | 0.657 |
| velocity_burst | 0.443 | 0.850 | 0.850 |

## Attack recall per pattern

| pattern | rules v1 | model | rules + model |
|---|---|---|---|
| amount_spike | 0.808 | 0.923 | 0.981 |
| card_testing | 0.857 | 1 | 1 |
| impossible_travel | 0.854 | 1 | 1 |
| velocity_burst | 1 | 1 | 1 |

## What the model uses (gain, top 10)

| feature | gain |
|---|---|
| card_probes_10m | 3,180 |
| card_txns_10m | 1,454 |
| log_amount | 847.525 |
| card_probe_declines_10m | 710.398 |
| travel_kmh | 562.919 |
| mcc_5411 | 425.472 |
| mcc_4111 | 401.977 |
| mcc_5732 | 373.946 |
| amount_ratio | 370.235 |
| mcc_5812 | 298.249 |

