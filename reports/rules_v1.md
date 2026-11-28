# Rules evaluation (rules-v1, 2.08)

Synthetic data, seed 42, 42 simulated days, 1.5% fraud (oversampled, #28). Labels are instant (#39).
Thresholds of v1 were set looking at all days: **only TEST days (29-42) are held out.**
Denominator = every labeled fraud txn, scored or not (#72). Costs and limits: decision #62.

Offline replay vs the stream: same action on **99.997%** of txns (the rest: micro-batch grouping, 2.07).

## Held-out comparison (TEST days)

Best sweep setting on TUNE days (lowest cost that meets #62): probe_max_amount=5.0, spike_ratio=4.0, velocity_count=4

| metric | v1 (stream) | best on tune (replay) |
|---|---|---|
| intervention_rate | 0.010 | 0.014 |
| txn_recall | 0.534 | 0.613 |
| dollar_recall | 0.643 | 0.757 |
| decline_precision | 0.894 | 0.894 |
| step_up_fp_per_tp | 1.009 | 1.420 |
| review_cases_per_day | 6.714 | 10.500 |
| cost_total | 123,050 | 85,785 |
| cost_saved_share | 0.634 | 0.745 |
| meets_spec | yes | yes |

## Sweep (TUNE days, sorted by cost)

| probe_max_amount / spike_ratio / velocity_count | intervention_rate | txn_recall | dollar_recall | decline_precision | step_up_fp_per_tp | review_cases_per_day | cost_total | cost_saved_share | meets_spec |
|---|---|---|---|---|---|---|---|---|---|
| (5.0, 4.0, 4) | 0.014 | 0.575 | 0.757 | 0.932 | 1.221 | 9.280 | 168,156 | 0.746 | yes |
| (10.0, 4.0, 4) | 0.015 | 0.575 | 0.757 | 0.713 | 1.338 | 9.280 | 169,280 | 0.744 | yes |
| (3.0, 4.0, 4) | 0.013 | 0.490 | 0.734 | 0.957 | 1.107 | 8.840 | 184,400 | 0.721 | yes |
| (5.0, 5.0, 4) | 0.012 | 0.567 | 0.717 | 0.932 | 1.018 | 5.600 | 192,711 | 0.708 | yes |
| (10.0, 5.0, 4) | 0.013 | 0.567 | 0.717 | 0.713 | 1.136 | 5.600 | 193,837 | 0.707 | yes |
| (3.0, 5.0, 4) | 0.011 | 0.481 | 0.695 | 0.957 | 0.905 | 5.120 | 208,950 | 0.684 | yes |
| (5.0, 4.0, 5) | 0.011 | 0.514 | 0.688 | 0.932 | 1.098 | 9.280 | 213,159 | 0.678 | yes |
| (10.0, 4.0, 5) | 0.012 | 0.514 | 0.688 | 0.713 | 1.271 | 9.280 | 214,272 | 0.676 | yes |
| (5.0, 6.0, 4) | 0.011 | 0.556 | 0.681 | 0.932 | 0.974 | 4.280 | 215,553 | 0.674 | yes |
| (10.0, 6.0, 4) | 0.012 | 0.555 | 0.681 | 0.713 | 1.095 | 4.280 | 216,679 | 0.672 | yes |
| (3.0, 4.0, 5) | 0.010 | 0.422 | 0.665 | 0.957 | 0.980 | 8.840 | 229,585 | 0.653 | yes |
| (3.0, 6.0, 4) | 0.010 | 0.470 | 0.659 | 0.957 | 0.859 | 3.800 | 231,792 | 0.649 | yes |
| (5.0, 5.0, 5) | 0.009 | 0.505 | 0.648 | 0.932 | 0.848 | 5.600 | 237,764 | 0.640 | yes |
| (10.0, 5.0, 5) | 0.010 | 0.506 | 0.648 | 0.713 | 1.023 | 5.600 | 238,879 | 0.639 | yes |
| (5.0, 4.0, 6) | 0.009 | 0.452 | 0.634 | 0.932 | 1.065 | 9.280 | 248,673 | 0.624 | yes |
| (10.0, 4.0, 6) | 0.010 | 0.454 | 0.636 | 0.713 | 1.328 | 9.280 | 248,718 | 0.624 | yes |
| (3.0, 5.0, 5) | 0.008 | 0.413 | 0.626 | 0.957 | 0.725 | 5.120 | 254,185 | 0.615 | yes |
| (5.0, 6.0, 5) | 0.009 | 0.494 | 0.612 | 0.932 | 0.788 | 4.280 | 260,606 | 0.606 | yes |
| (10.0, 6.0, 5) | 0.010 | 0.494 | 0.612 | 0.713 | 0.967 | 4.280 | 261,721 | 0.604 | yes |
| (3.0, 4.0, 6) | 0.008 | 0.355 | 0.611 | 0.957 | 0.927 | 8.840 | 265,239 | 0.599 | yes |
| (5.0, 5.0, 6) | 0.007 | 0.443 | 0.595 | 0.932 | 0.734 | 5.600 | 273,277 | 0.587 | yes |
| (10.0, 5.0, 6) | 0.008 | 0.445 | 0.596 | 0.713 | 1.003 | 5.600 | 273,323 | 0.587 | yes |
| (3.0, 6.0, 5) | 0.008 | 0.402 | 0.590 | 0.957 | 0.660 | 3.800 | 277,028 | 0.581 | yes |
| (3.0, 5.0, 6) | 0.006 | 0.347 | 0.572 | 0.957 | 0.580 | 5.120 | 289,838 | 0.562 | yes |
| (5.0, 6.0, 6) | 0.007 | 0.432 | 0.559 | 0.932 | 0.649 | 4.280 | 296,119 | 0.552 | yes |
| (10.0, 6.0, 6) | 0.008 | 0.433 | 0.560 | 0.713 | 0.929 | 4.280 | 296,165 | 0.552 | yes |
| (3.0, 6.0, 6) | 0.005 | 0.335 | 0.536 | 0.957 | 0.486 | 3.800 | 312,680 | 0.527 | yes |

## v1 in detail (stream output)

### v1
**tune (days 4-28)**

| metric | value |
|---|---|
| txns | 112,201 |
| fraud_txns | 1,691 |
| intervention_rate | 0.009 |
| txn_recall | 0.500 |
| dollar_recall | 0.646 |
| decline_precision | 0.932 |
| step_up_fp_per_tp | 0.849 |
| review_cases_per_day | 5.600 |
| review_share | 0.001 |
| cost_total | 239,527 |
| cost_no_rules | 661,027 |
| cost_saved_share | 0.638 |
| meets_spec | yes |

| pattern | txns | txn_recall | dollar_recall | attacks | attack_recall | median_min_to_catch |
|---|---|---|---|---|---|---|
| amount_spike | 116 | 0.793 | 0.869 | 116 | 0.793 | 0.000 |
| card_testing | 711 | 0.477 | 0.846 | 55 | 0.945 | 0.254 |
| impossible_travel | 88 | 0.636 | 0.630 | 61 | 0.918 | 0.000 |
| velocity_burst | 776 | 0.461 | 0.433 | 104 | 1 | 3.518 |

| reason | hits | fraud | precision |
|---|---|---|---|
| AMOUNT_5X_NORM | 296 | 92 | 0.311 |
| CARD_TEST_FOLLOWUP | 92 | 21 | 0.228 |
| CARD_TEST_PROBE | 59 | 53 | 0.898 |
| IMPOSSIBLE_TRAVEL | 58 | 56 | 0.966 |
| VEL_5_IN_10M | 565 | 379 | 0.671 |

| action | txns | fraud | precision | fp_per_tp |
|---|---|---|---|---|
| allow | 111,154 | 1,109 | 0.010 | 99.229 |
| decline | 117 | 109 | 0.932 | 0.073 |
| review | 107 | 28 | 0.262 | 2.821 |
| step_up | 823 | 445 | 0.541 | 0.849 |

**test (days 29-42)**

| metric | value |
|---|---|
| txns | 62,603 |
| fraud_txns | 1,096 |
| intervention_rate | 0.010 |
| txn_recall | 0.534 |
| dollar_recall | 0.643 |
| decline_precision | 0.894 |
| step_up_fp_per_tp | 1.009 |
| review_cases_per_day | 6.714 |
| review_share | 0.002 |
| cost_total | 123,050 |
| cost_no_rules | 335,953 |
| cost_saved_share | 0.634 |
| meets_spec | yes |

| pattern | txns | txn_recall | dollar_recall | attacks | attack_recall | median_min_to_catch |
|---|---|---|---|---|---|---|
| amount_spike | 52 | 0.808 | 0.847 | 52 | 0.808 | 0.000 |
| card_testing | 597 | 0.556 | 0.427 | 49 | 0.857 | 0.050 |
| impossible_travel | 60 | 0.583 | 0.601 | 41 | 0.854 | 0.000 |
| velocity_burst | 387 | 0.455 | 0.443 | 53 | 1 | 3.626 |

| reason | hits | fraud | precision |
|---|---|---|---|
| AMOUNT_5X_NORM | 160 | 42 | 0.263 |
| CARD_TEST_FOLLOWUP | 71 | 13 | 0.183 |
| CARD_TEST_PROBE | 50 | 49 | 0.980 |
| IMPOSSIBLE_TRAVEL | 44 | 35 | 0.795 |
| VEL_5_IN_10M | 294 | 194 | 0.660 |

| action | txns | fraud | precision | fp_per_tp |
|---|---|---|---|---|
| allow | 62,001 | 780 | 0.013 | 78.488 |
| decline | 94 | 84 | 0.894 | 0.119 |
| review | 64 | 11 | 0.172 | 4.818 |
| step_up | 444 | 221 | 0.498 | 1.009 |

