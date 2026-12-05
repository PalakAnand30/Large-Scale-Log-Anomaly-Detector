# Phase B measured offline results

All figures below are generated from saved evidence.

PR-AUC means average precision. Brackets are 95% time-block bootstrap confidence intervals.

| Detector | Precision | Recall | F1 | PR-AUC | ROC-AUC |
|---|---:|---:|---:|---:|---:|
| logistic_regression | 0.919 [0.891, 0.942] | 0.801 [0.775, 0.824] | 0.856 [0.836, 0.875] | 0.918 [0.901, 0.932] | 0.963 [0.956, 0.970] |
| random_forest | 0.978 [0.968, 0.987] | 0.847 [0.814, 0.877] | 0.908 [0.887, 0.926] | 0.940 [0.926, 0.953] | 0.966 [0.958, 0.974] |
| gbt | 0.954 [0.937, 0.966] | 0.862 [0.832, 0.891] | 0.906 [0.885, 0.923] | 0.936 [0.921, 0.950] | 0.968 [0.961, 0.975] |
| ensemble | 0.958 [0.945, 0.968] | 0.850 [0.823, 0.876] | 0.901 [0.882, 0.917] | 0.940 [0.925, 0.953] | 0.969 [0.961, 0.976] |
| rule_error_rate | 0.820 [0.750, 0.867] | 0.304 [0.216, 0.394] | 0.443 [0.338, 0.538] | 0.453 [0.364, 0.537] | 0.655 [0.596, 0.717] |
| rule_p95_latency_ms | 0.488 [0.410, 0.554] | 0.585 [0.503, 0.671] | 0.532 [0.458, 0.596] | 0.481 [0.401, 0.561] | 0.772 [0.721, 0.827] |
| rule_rare_template_rate | 1.000 [1.000, 1.000] | 0.331 [0.232, 0.424] | 0.498 [0.377, 0.596] | 0.438 [0.343, 0.523] | 0.666 [0.616, 0.712] |
| rule_or | 0.837 [0.789, 0.876] | 0.716 [0.668, 0.763] | 0.772 [0.729, 0.809] | 0.748 [0.697, 0.791] | 0.852 [0.827, 0.877] |
| rolling_zscore | 0.490 [0.414, 0.561] | 0.556 [0.474, 0.643] | 0.521 [0.450, 0.586] | 0.390 [0.311, 0.476] | 0.764 [0.713, 0.816] |
| isolation_forest | 0.839 [0.800, 0.870] | 0.794 [0.766, 0.819] | 0.816 [0.788, 0.839] | 0.887 [0.863, 0.906] | 0.955 [0.947, 0.962] |

Validation-selected baseline: **isolation_forest** (F1 0.801573). Best ML: **random_forest** (F1 0.907124).
Registered **random_forest** as `log-anomaly-selected` version `1` with alias `validated`. Strict validation improvement over the baseline: **True**.

## Held-out anomaly types

Training AND validation exclude all windows containing the held-out type. Test retains every type. Target-only metrics use pure held-out-type windows plus normal controls.

| Held-out type | Detector | Overall test F1 | Target-only recall | Target-only PR-AUC |
|---|---|---:|---:|---:|
| error_spike | ensemble | 0.746 [0.664, 0.821] | 0.026 [0.012, 0.042] | 0.575 [0.480, 0.647] |
| error_spike | rule_or | 0.744 [0.701, 0.781] | 0.553 [0.506, 0.597] | 0.536 [0.475, 0.582] |
| latency_spike | ensemble | 0.743 [0.680, 0.796] | 0.002 [0.000, 0.008] | 0.428 [0.328, 0.523] |
| latency_spike | rule_or | 0.740 [0.676, 0.792] | 0.002 [0.000, 0.008] | 0.047 [0.030, 0.065] |
| rare_template_burst | ensemble | 0.689 [0.609, 0.761] | 0.004 [0.000, 0.009] | 0.091 [0.061, 0.126] |
| rare_template_burst | isolation_forest | 0.614 [0.549, 0.671] | 0.082 [0.058, 0.109] | 0.107 [0.071, 0.151] |

## Stricter labels

The models and thresholds below were refitted/retuned for the at-least-50% definition using the same temporal splits. These are separate tasks.

| Detector | Majority-label F1 | Majority-label PR-AUC |
|---|---:|---:|
| logistic_regression | 0.804 [0.770, 0.831] | 0.886 [0.852, 0.910] |
| random_forest | 0.815 [0.785, 0.839] | 0.874 [0.839, 0.901] |
| gbt | 0.804 [0.774, 0.830] | 0.874 [0.842, 0.897] |
| ensemble | 0.811 [0.776, 0.839] | 0.892 [0.860, 0.914] |
| rule_error_rate | 0.482 [0.367, 0.574] | 0.405 [0.294, 0.513] |
| rule_p95_latency_ms | 0.401 [0.340, 0.452] | 0.300 [0.237, 0.366] |
| rule_rare_template_rate | 0.439 [0.336, 0.516] | 0.357 [0.263, 0.449] |
| rule_or | 0.663 [0.594, 0.718] | 0.765 [0.708, 0.803] |
| rolling_zscore | 0.442 [0.338, 0.522] | 0.245 [0.177, 0.316] |
| isolation_forest | 0.734 [0.694, 0.766] | 0.743 [0.678, 0.797] |

## Legacy split diagnostic

Matched 80/20 training sizes and fixed 0.5 thresholds; different test compositions mean this is a diagnostic, not a causal estimate. Positive deltas indicate inflation; negative deltas indicate lower random-split scores.

| Model | Chronological F1 | Random-split F1 | F1 difference | PR-AUC difference |
|---|---:|---:|---:|---:|
| logistic_regression | 0.825569 | 0.810624 | -0.014945 | -0.004503 |
| random_forest | 0.908908 | 0.914043 | +0.005136 | +0.008408 |
| gbt | 0.904987 | 0.912553 | +0.007566 | +0.006756 |
| ensemble | 0.899288 | 0.898032 | -0.001256 | +0.005448 |

## Offline time to detect

Burst start to the first flagged containing window's END; closed-window availability proxy, not streaming latency. Medians/p95 condition on detection; missed bursts are shown explicitly.

| Detector | Detected / eligible bursts | Median seconds | p95 seconds |
|---|---:|---:|---:|
| logistic_regression | 74 / 74 | 6.25 | 12.174999999999997 |
| random_forest | 74 / 74 | 5.5 | 11.199999999999989 |
| gbt | 74 / 74 | 5.5 | 11.199999999999989 |
| ensemble | 74 / 74 | 5.5 | 11.199999999999989 |
| rule_error_rate | 36 / 74 | 7.0 | 22.125 |
| rule_p95_latency_ms | 67 / 74 | 6.0 | 13.049999999999994 |
| rule_rare_template_rate | 31 / 74 | 7.0 | 31.75 |
| rule_or | 73 / 74 | 7.0 | 12.899999999999991 |
| rolling_zscore | 66 / 74 | 5.75 | 13.5 |
| isolation_forest | 74 / 74 | 5.75 | 11.849999999999994 |

Per-type metrics, uncertainty intervals, strict-label type holdouts and per-type delays are saved in `offline_metrics.json`. Window predictions and exact threshold settings are saved locally and logged to MLflow. No online or cloud deployment has been exercised.
