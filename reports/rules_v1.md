# Rules evaluation (rules-v1, 2.08)

Synthetic data, seed 42, 42 simulated days, 1.5% fraud (oversampled, #28). Labels are instant (#39) and noisy (#116, #117).
Thresholds of v1 were set looking at all days: **only TEST days (29-42) are held out.**
Denominator = every labeled fraud txn, scored or not (#72). Costs and limits: decision #62.
Costs are **assumptions** (#62 unit costs, #93: a step-up stops 80% of fraud). At 1.5% prevalence, precision and false alarms per fraud look ~10x better than at a real 0.1-0.2%. One seed: no confidence intervals.

Offline replay vs the stream: same action on **100.000%** of txns (the rest: micro-batch grouping, 2.07).

## Held-out comparison (TEST days)

Best sweep setting on TUNE days (lowest cost that meets #62): probe_max_amount=5.0, spike_ratio=4.0, velocity_count=4

| metric | v1 (stream) | best on tune (replay) |
|---|---|---|
| intervention_rate | 0.011 | 0.015 |
| txn_recall | 0.407 | 0.451 |
| dollar_recall | 0.647 | 0.695 |
| decline_precision | 0.547 | 0.547 |
| step_up_fp_per_tp | 1.667 | 2.285 |
| review_cases_per_day | 6.500 | 10.214 |
| cost_total | 134,792 | 124,844 |
| cost_saved_share | 0.511 | 0.547 |
| meets_spec | yes | yes |

## Sweep (TUNE days, sorted by cost)

| probe_max_amount / spike_ratio / velocity_count | intervention_rate | txn_recall | dollar_recall | decline_precision | step_up_fp_per_tp | review_cases_per_day | cost_total | cost_saved_share | meets_spec |
|---|---|---|---|---|---|---|---|---|---|
| (5.0, 4.0, 4) | 0.014 | 0.461 | 0.716 | 0.585 | 2.412 | 9.560 | 233,495 | 0.568 | yes |
| (10.0, 4.0, 4) | 0.015 | 0.462 | 0.717 | 0.444 | 2.585 | 9.560 | 234,873 | 0.565 | **no** |
| (3.0, 4.0, 4) | 0.014 | 0.366 | 0.706 | 0.548 | 2.251 | 8.920 | 239,803 | 0.556 | yes |
| (5.0, 5.0, 4) | 0.012 | 0.455 | 0.659 | 0.585 | 2.139 | 6.160 | 256,336 | 0.525 | yes |
| (5.0, 4.0, 5) | 0.012 | 0.425 | 0.661 | 0.585 | 2.152 | 9.560 | 256,363 | 0.525 | yes |
| (10.0, 5.0, 4) | 0.013 | 0.456 | 0.660 | 0.444 | 2.313 | 6.160 | 257,713 | 0.523 | **no** |
| (10.0, 4.0, 5) | 0.013 | 0.426 | 0.662 | 0.444 | 2.413 | 9.560 | 257,758 | 0.523 | **no** |
| (3.0, 5.0, 4) | 0.012 | 0.360 | 0.650 | 0.548 | 1.981 | 5.520 | 262,644 | 0.514 | yes |
| (3.0, 4.0, 5) | 0.011 | 0.326 | 0.651 | 0.548 | 2.007 | 8.920 | 262,775 | 0.513 | yes |
| (5.0, 6.0, 4) | 0.012 | 0.451 | 0.639 | 0.585 | 2.045 | 4.880 | 264,863 | 0.510 | yes |
| (10.0, 6.0, 4) | 0.013 | 0.452 | 0.640 | 0.444 | 2.219 | 4.880 | 266,241 | 0.507 | **no** |
| (3.0, 6.0, 4) | 0.011 | 0.356 | 0.630 | 0.548 | 1.888 | 4.240 | 271,171 | 0.498 | yes |
| (5.0, 5.0, 5) | 0.010 | 0.418 | 0.604 | 0.585 | 1.809 | 6.160 | 279,203 | 0.483 | yes |
| (10.0, 5.0, 5) | 0.011 | 0.420 | 0.605 | 0.444 | 2.073 | 6.160 | 280,599 | 0.480 | **no** |
| (5.0, 4.0, 6) | 0.010 | 0.389 | 0.602 | 0.585 | 2.017 | 9.560 | 281,107 | 0.479 | yes |
| (10.0, 4.0, 6) | 0.011 | 0.392 | 0.602 | 0.444 | 2.419 | 9.560 | 282,461 | 0.477 | **no** |
| (3.0, 5.0, 5) | 0.009 | 0.319 | 0.595 | 0.548 | 1.661 | 5.520 | 285,615 | 0.471 | yes |
| (3.0, 4.0, 6) | 0.009 | 0.288 | 0.592 | 0.548 | 1.855 | 8.920 | 287,572 | 0.468 | yes |
| (5.0, 6.0, 5) | 0.009 | 0.414 | 0.584 | 0.585 | 1.694 | 4.880 | 287,779 | 0.467 | yes |
| (10.0, 6.0, 5) | 0.010 | 0.416 | 0.585 | 0.444 | 1.961 | 4.880 | 289,175 | 0.465 | **no** |
| (3.0, 6.0, 5) | 0.008 | 0.315 | 0.575 | 0.548 | 1.545 | 4.240 | 294,192 | 0.455 | yes |
| (5.0, 5.0, 6) | 0.008 | 0.382 | 0.545 | 0.585 | 1.571 | 6.160 | 303,989 | 0.437 | yes |
| (10.0, 5.0, 6) | 0.009 | 0.385 | 0.546 | 0.444 | 1.987 | 6.160 | 305,343 | 0.435 | **no** |
| (3.0, 5.0, 6) | 0.007 | 0.281 | 0.536 | 0.548 | 1.397 | 5.520 | 310,454 | 0.425 | yes |
| (5.0, 6.0, 6) | 0.007 | 0.378 | 0.525 | 0.585 | 1.416 | 4.880 | 312,565 | 0.421 | yes |
| (10.0, 6.0, 6) | 0.008 | 0.380 | 0.525 | 0.444 | 1.840 | 4.880 | 313,919 | 0.419 | **no** |
| (3.0, 6.0, 6) | 0.006 | 0.277 | 0.515 | 0.548 | 1.237 | 4.240 | 319,030 | 0.409 | yes |

## v1 in detail (stream output)

### v1
**tune (days 4-28)**

| metric | value |
|---|---|
| txns | 112,996 |
| fraud_txns | 1,848 |
| intervention_rate | 0.010 |
| txn_recall | 0.417 |
| dollar_recall | 0.604 |
| decline_precision | 0.585 |
| step_up_fp_per_tp | 1.809 |
| review_cases_per_day | 6.160 |
| review_share | 0.001 |
| cost_total | 279,263 |
| cost_no_rules | 540,058 |
| cost_saved_share | 0.483 |
| meets_spec | yes |

| pattern | txns | txn_recall | dollar_recall | attacks | attack_recall | median_min_to_catch |
|---|---|---|---|---|---|---|
| account_takeover | 195 | 0.000 | 0.000 | 47 | 0.000 | - |
| amount_spike | 133 | 0.466 | 0.809 | 133 | 0.466 | 0.000 |
| card_testing | 857 | 0.463 | 0.553 | 58 | 0.828 | 0.000 |
| impossible_travel | 165 | 0.424 | 0.401 | 121 | 0.554 | 0.000 |
| velocity_burst | 498 | 0.484 | 0.488 | 65 | 1 | 3.315 |

| reason | hits | fraud | precision |
|---|---|---|---|
| AMOUNT_5X_NORM | 326 | 61 | 0.187 |
| CARD_TEST_FOLLOWUP | 65 | 9 | 0.138 |
| CARD_TEST_PROBE | 41 | 30 | 0.732 |
| IMPOSSIBLE_TRAVEL | 130 | 70 | 0.538 |
| VEL_5_IN_10M | 554 | 250 | 0.451 |

| action | txns | fraud | precision | fp_per_tp |
|---|---|---|---|---|
| allow | 111,893 | 1,436 | 0.013 | 76.920 |
| decline | 171 | 100 | 0.585 | 0.710 |
| review | 109 | 19 | 0.174 | 4.737 |
| step_up | 823 | 293 | 0.356 | 1.809 |

**test (days 29-42)**

| metric | value |
|---|---|
| txns | 62,856 |
| fraud_txns | 973 |
| intervention_rate | 0.011 |
| txn_recall | 0.407 |
| dollar_recall | 0.647 |
| decline_precision | 0.547 |
| step_up_fp_per_tp | 1.667 |
| review_cases_per_day | 6.500 |
| review_share | 0.001 |
| cost_total | 134,792 |
| cost_no_rules | 275,768 |
| cost_saved_share | 0.511 |
| meets_spec | yes |

| pattern | txns | txn_recall | dollar_recall | attacks | attack_recall | median_min_to_catch |
|---|---|---|---|---|---|---|
| account_takeover | 125 | 0.000 | 0.000 | 29 | 0.000 | - |
| amount_spike | 87 | 0.552 | 0.951 | 87 | 0.552 | 0.000 |
| card_testing | 404 | 0.438 | 0.666 | 29 | 0.793 | 0.000 |
| impossible_travel | 68 | 0.382 | 0.285 | 54 | 0.481 | 0.000 |
| velocity_burst | 289 | 0.502 | 0.499 | 36 | 1 | 3.599 |

| reason | hits | fraud | precision |
|---|---|---|---|
| AMOUNT_5X_NORM | 205 | 48 | 0.234 |
| CARD_TEST_FOLLOWUP | 42 | 11 | 0.262 |
| CARD_TEST_PROBE | 25 | 21 | 0.840 |
| IMPOSSIBLE_TRAVEL | 61 | 26 | 0.426 |
| VEL_5_IN_10M | 338 | 154 | 0.456 |

| action | txns | fraud | precision | fp_per_tp |
|---|---|---|---|---|
| allow | 62,193 | 721 | 0.012 | 85.259 |
| decline | 86 | 47 | 0.547 | 0.830 |
| review | 73 | 16 | 0.219 | 3.562 |
| step_up | 504 | 189 | 0.375 | 1.667 |

