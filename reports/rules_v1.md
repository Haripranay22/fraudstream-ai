# Rules evaluation (rules-v1, 2.08)

> **Pre-#116 data.** Measured before the harder data (look-alikes, account takeover, label noise). Regenerate after a full re-run.

Synthetic data, seed 42, 42 simulated days, 1.5% fraud (oversampled, #28). Labels are instant (#39).
Thresholds of v1 were set looking at all days: **only TEST days (29-42) are held out.**
Denominator = every labeled fraud txn, scored or not (#72). Costs and limits: decision #62.
Costs are **assumptions** (#62 unit costs, #93: a step-up stops 80% of fraud). At 1.5% prevalence, precision and false alarms per fraud look ~10x better than at a real 0.1-0.2%. One seed: no confidence intervals.

Offline replay vs the stream: same action on **100.000%** of txns (the rest: micro-batch grouping, 2.07).

## Held-out comparison (TEST days)

Best sweep setting on TUNE days (lowest cost that meets #62): probe_max_amount=5.0, spike_ratio=4.0, velocity_count=4

| metric | v1 (stream) | best on tune (replay) |
|---|---|---|
| intervention_rate | 0.010 | 0.014 |
| txn_recall | 0.553 | 0.613 |
| dollar_recall | 0.643 | 0.757 |
| decline_precision | 0.894 | 0.894 |
| step_up_fp_per_tp | 1.009 | 1.420 |
| review_cases_per_day | 6.786 | 10.500 |
| cost_total | 158,585 | 129,100 |
| cost_saved_share | 0.528 | 0.616 |
| meets_spec | yes | yes |

## Sweep (TUNE days, sorted by cost)

| probe_max_amount / spike_ratio / velocity_count | intervention_rate | txn_recall | dollar_recall | decline_precision | step_up_fp_per_tp | review_cases_per_day | cost_total | cost_saved_share | meets_spec |
|---|---|---|---|---|---|---|---|---|---|
| (5.0, 4.0, 4) | 0.014 | 0.575 | 0.757 | 0.932 | 1.221 | 9.280 | 257,697 | 0.610 | yes |
| (10.0, 4.0, 4) | 0.015 | 0.575 | 0.757 | 0.713 | 1.338 | 9.280 | 258,779 | 0.609 | yes |
| (3.0, 4.0, 4) | 0.013 | 0.490 | 0.734 | 0.957 | 1.107 | 8.840 | 271,200 | 0.590 | yes |
| (5.0, 5.0, 4) | 0.012 | 0.567 | 0.717 | 0.932 | 1.018 | 5.600 | 277,399 | 0.580 | yes |
| (10.0, 5.0, 4) | 0.013 | 0.567 | 0.717 | 0.713 | 1.136 | 5.600 | 278,482 | 0.579 | yes |
| (3.0, 5.0, 4) | 0.011 | 0.481 | 0.695 | 0.957 | 0.905 | 5.120 | 290,897 | 0.560 | yes |
| (5.0, 4.0, 5) | 0.011 | 0.514 | 0.688 | 0.932 | 1.098 | 9.280 | 293,626 | 0.556 | yes |
| (10.0, 4.0, 5) | 0.012 | 0.514 | 0.688 | 0.713 | 1.271 | 9.280 | 294,705 | 0.554 | yes |
| (5.0, 6.0, 4) | 0.011 | 0.556 | 0.681 | 0.932 | 0.974 | 4.280 | 296,026 | 0.552 | yes |
| (10.0, 6.0, 4) | 0.012 | 0.555 | 0.681 | 0.713 | 1.095 | 4.280 | 297,109 | 0.551 | yes |
| (3.0, 4.0, 5) | 0.010 | 0.422 | 0.665 | 0.957 | 0.980 | 8.840 | 307,274 | 0.535 | yes |
| (3.0, 6.0, 4) | 0.010 | 0.470 | 0.659 | 0.957 | 0.859 | 3.800 | 309,524 | 0.532 | yes |
| (5.0, 5.0, 5) | 0.009 | 0.505 | 0.648 | 0.932 | 0.848 | 5.600 | 313,368 | 0.526 | yes |
| (10.0, 5.0, 5) | 0.010 | 0.506 | 0.648 | 0.713 | 1.023 | 5.600 | 314,449 | 0.524 | yes |
| (5.0, 4.0, 6) | 0.009 | 0.452 | 0.634 | 0.932 | 1.065 | 9.280 | 321,987 | 0.513 | yes |
| (10.0, 4.0, 6) | 0.010 | 0.454 | 0.636 | 0.713 | 1.328 | 9.280 | 322,217 | 0.513 | yes |
| (3.0, 5.0, 5) | 0.008 | 0.413 | 0.626 | 0.957 | 0.725 | 5.120 | 327,012 | 0.505 | yes |
| (5.0, 6.0, 5) | 0.009 | 0.494 | 0.612 | 0.932 | 0.788 | 4.280 | 331,995 | 0.498 | yes |
| (10.0, 6.0, 5) | 0.010 | 0.494 | 0.612 | 0.713 | 0.967 | 4.280 | 333,077 | 0.496 | yes |
| (3.0, 4.0, 6) | 0.008 | 0.355 | 0.611 | 0.957 | 0.927 | 8.840 | 335,746 | 0.492 | yes |
| (5.0, 5.0, 6) | 0.007 | 0.443 | 0.595 | 0.932 | 0.734 | 5.600 | 341,727 | 0.483 | yes |
| (10.0, 5.0, 6) | 0.008 | 0.445 | 0.596 | 0.713 | 1.003 | 5.600 | 341,960 | 0.483 | yes |
| (3.0, 6.0, 5) | 0.008 | 0.402 | 0.590 | 0.957 | 0.660 | 3.800 | 345,639 | 0.477 | yes |
| (3.0, 5.0, 6) | 0.006 | 0.347 | 0.572 | 0.957 | 0.580 | 5.120 | 355,482 | 0.462 | yes |
| (5.0, 6.0, 6) | 0.007 | 0.432 | 0.559 | 0.932 | 0.649 | 4.280 | 360,354 | 0.455 | yes |
| (10.0, 6.0, 6) | 0.008 | 0.433 | 0.560 | 0.713 | 0.929 | 4.280 | 360,587 | 0.455 | yes |
| (3.0, 6.0, 6) | 0.005 | 0.335 | 0.536 | 0.957 | 0.486 | 3.800 | 374,109 | 0.434 | yes |

## v1 in detail (stream output)

### v1
**tune (days 4-28)**

| metric | value |
|---|---|
| txns | 112,201 |
| fraud_txns | 1,691 |
| intervention_rate | 0.009 |
| txn_recall | 0.503 |
| dollar_recall | 0.648 |
| decline_precision | 0.932 |
| step_up_fp_per_tp | 0.848 |
| review_cases_per_day | 5.600 |
| review_share | 0.001 |
| cost_total | 313,439 |
| cost_no_rules | 661,027 |
| cost_saved_share | 0.526 |
| meets_spec | yes |

| pattern | txns | txn_recall | dollar_recall | attacks | attack_recall | median_min_to_catch |
|---|---|---|---|---|---|---|
| amount_spike | 116 | 0.793 | 0.869 | 116 | 0.793 | 0.000 |
| card_testing | 711 | 0.481 | 0.845 | 55 | 0.945 | 0.000 |
| impossible_travel | 88 | 0.636 | 0.630 | 61 | 0.918 | 0.000 |
| velocity_burst | 776 | 0.464 | 0.438 | 104 | 1 | 3.494 |

| reason | hits | fraud | precision |
|---|---|---|---|
| AMOUNT_5X_NORM | 296 | 92 | 0.311 |
| CARD_TEST_FOLLOWUP | 92 | 21 | 0.228 |
| CARD_TEST_PROBE | 59 | 53 | 0.898 |
| IMPOSSIBLE_TRAVEL | 58 | 56 | 0.966 |
| VEL_5_IN_10M | 568 | 381 | 0.671 |

| action | txns | fraud | precision | fp_per_tp |
|---|---|---|---|---|
| allow | 111,151 | 1,107 | 0.010 | 99.407 |
| decline | 117 | 109 | 0.932 | 0.073 |
| review | 107 | 28 | 0.262 | 2.821 |
| step_up | 826 | 447 | 0.541 | 0.848 |

**test (days 29-42)**

| metric | value |
|---|---|
| txns | 62,603 |
| fraud_txns | 1,096 |
| intervention_rate | 0.010 |
| txn_recall | 0.553 |
| dollar_recall | 0.643 |
| decline_precision | 0.894 |
| step_up_fp_per_tp | 1.009 |
| review_cases_per_day | 6.786 |
| review_share | 0.002 |
| cost_total | 158,585 |
| cost_no_rules | 335,953 |
| cost_saved_share | 0.528 |
| meets_spec | yes |

| pattern | txns | txn_recall | dollar_recall | attacks | attack_recall | median_min_to_catch |
|---|---|---|---|---|---|---|
| amount_spike | 52 | 0.808 | 0.847 | 52 | 0.808 | 0.000 |
| card_testing | 597 | 0.590 | 0.432 | 49 | 0.857 | 0.000 |
| impossible_travel | 60 | 0.583 | 0.601 | 41 | 0.854 | 0.000 |
| velocity_burst | 387 | 0.457 | 0.443 | 53 | 1 | 3.626 |

| reason | hits | fraud | precision |
|---|---|---|---|
| AMOUNT_5X_NORM | 160 | 42 | 0.263 |
| CARD_TEST_FOLLOWUP | 71 | 13 | 0.183 |
| CARD_TEST_PROBE | 50 | 49 | 0.980 |
| IMPOSSIBLE_TRAVEL | 44 | 35 | 0.795 |
| VEL_5_IN_10M | 296 | 195 | 0.659 |

| action | txns | fraud | precision | fp_per_tp |
|---|---|---|---|---|
| allow | 61,999 | 779 | 0.013 | 78.588 |
| decline | 94 | 84 | 0.894 | 0.119 |
| review | 64 | 11 | 0.172 | 4.818 |
| step_up | 446 | 222 | 0.498 | 1.009 |

