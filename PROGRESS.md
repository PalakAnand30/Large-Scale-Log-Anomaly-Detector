# Progress

Last checkpoint: 2026-12-05 — **Phase B complete**. Stop here and wait for
the user to say **"continue to Phase C"**. No push is authorized.

No AWS resources, remote Kubernetes commands or Docker services were used.
All training, evaluation, MLflow tracking and model registration ran locally.

## Phase checklist

- [x] Phase A: setup audit, reproducible dataset, feature fixes and tests.
- [x] Phase B: purged chronological splits and regression tests for temporal overlap.
- [x] Validation-only tuning of single-feature/OR/rolling/Isolation Forest baselines.
- [x] Spark MLlib LR/RF/GBT, keyed soft voting and validation-tuned thresholds.
- [x] Each anomaly type excluded from both train and validation; all baselines repeated.
- [x] Both any-event and at-least-half labels evaluated with separate fits/tuning.
- [x] Test metrics, time-block bootstrap CIs, per-type metrics and offline detection delays.
- [x] One legacy Spark randomSplit diagnostic and matched chronological controls.
- [x] Real model artifacts/registry round trip, local MLflow logs, saved JSON and charts.
- [x] Lint/tests, independent result checks, reconstructed split audit and local checkpoint.
- [ ] Phase C: local Docker streaming run — not started.
- [ ] Phase D: Kubernetes manifests validated locally — not started.
- [ ] Phase E: evidence-backed README/CI/CV rewrite — not started.

## Evidence and reproduction

- Quantitative source: `results/offline_metrics.json`.
- Generated tables: `results/offline_report.md`; figures: `results/charts/`.
- Splits, settings, thresholds, validation metrics, run IDs and registration: `results/training_runs.json`.
- Final checks: `results/phase_b_tests.xml`, `results/phase_b_validation.json`, `results/split_audit.json`.
- Method, script inventory and commands: `docs/PHASE_B.md`.
- `make train` fits all experiments; `make evaluate` uses saved predictions; `make report` regenerates output.
- `make up` and `make stream-demo` remain gated until Phase C is authorized.
- Large predictions/model artifacts are saved locally under ignored `results/predictions/` and `mlruns/`.
  Their hashes/identities are recorded; each model/configuration and prediction file is also logged to MLflow.
- The Phase A dataset, manifest and evidence are retained. Original checkpoint: `af49e08`.
- Dataset SHA-256: `ec2d3bfb9f7da7bd35c6c9cafe271c153526e71810aa8b23e4288daed258f1fb`.

## Design decisions and fixes

Train/validation/test use the first 60%/next 20%/last 20% of unique window starts,
with windows purged at boundaries and an actual 30-second gap after the prior
cohort ends. All services at the same timestamp stay together. Splitting occurs
before any fitting. Main train/validation/test retained rows: 29995/9975/9990.
LR maxIter=40/regParam=0.01; RF 50 trees/depth 6; GBT 30 iterations/depth 3;
seed 42. These bounded settings were fixed before test inspection, not selected
by test results. All decision thresholds maximize validation anomaly-class F1.

A combined OR baseline prevents reliance only on weak individual feature rules.
Rolling scores use prior observations per service, shifting before rolling;
test history can update causally without labels. Isolation Forest is fitted
without labels, with max_samples/configuration and threshold chosen on validation.
Type holdouts remove every containing train/validation window, including
normal-looking events during a burst. Per-type tests use pure target-type
windows plus normal controls. Strict-label sensitivity refits/retunes the models.

PR-AUC is average precision; F1 uses positive anomaly class 1. CIs use 1,000
resamples of 300-second non-overlapping blocks, keeping services together.
Undefined AUCs are null and valid bootstrap counts are retained. Detection delay
uses the first flagged containing window END, never a pre-burst window start.
Misses are counted separately; this is an offline availability proxy.

Replaced unsafe cross-plan row IDs with natural-key identities and sequential
model transformations. MLflow now uses actual child artifact URIs. A round-trip
test caught equal `sparkml` basenames overwriting component directories during
pyfunc packing; unique component directory names fixed it. Real voting models
are logged for every ensemble run. The integration test shuffles prediction
rows to check identity alignment. Model exports now include a pinned pip version.

## Measured primary chronological test

| Detector | Precision | Recall | F1 [95% CI] | PR-AUC |
|---|---:|---:|---:|---:|
| random_forest | 0.978339 | 0.847405 | 0.908177 [0.887398, 0.925773] | 0.940304 |
| ensemble | 0.957717 | 0.849906 | 0.900596 [0.882128, 0.916698] | 0.939895 |
| gbt | 0.953665 | 0.862414 | 0.905747 [0.884976, 0.922979] | 0.936336 |
| logistic_regression | 0.918938 | 0.801126 | 0.855997 [0.835542, 0.874536] | 0.917684 |
| isolation_forest | 0.839392 | 0.794246 | 0.816195 [0.788170, 0.839375] | 0.887212 |
| rule_or | 0.836988 | 0.716073 | 0.771823 [0.728597, 0.809142] | 0.747526 |
| rule_error_rate | 0.819562 | 0.303940 | 0.443431 [0.338474, 0.538039] | 0.452841 |
| rule_p95_latency_ms | 0.488251 | 0.584740 | 0.532157 [0.457628, 0.596361] | 0.481162 |
| rule_rare_template_rate | 1.000000 | 0.331457 | 0.497886 [0.376592, 0.595827] | 0.438464 |
| rolling_zscore | 0.489807 | 0.555972 | 0.520797 [0.449822, 0.585717] | 0.389723 |

**Important negative result: novel anomaly detection is poor despite high main scores.**

| Held-out type | RF target recall | Ensemble target recall | Validation-selected baseline | Baseline target recall |
|---|---:|---:|---|---:|
| error_spike | 0.344710 | 0.025597 | rule_or | 0.552901 |
| latency_spike | 0.002439 | 0.002439 | rule_or | 0.002439 |
| rare_template_burst | 0.003650 | 0.003650 | isolation_forest | 0.082117 |

Majority-label test F1: RF 0.814864, ensemble 0.810886, Isolation Forest 0.733662.

The legacy random split had 9,847/9,865 test windows overlapping train (99.817537%); chronological tests had none. Matched 80/20 fixed-threshold random-minus-time F1 differences: RF +0.005136, ensemble -0.001256. Random split did not inflate every metric. Different test composition and one synthetic seed mean this diagnostic does not establish a causal inflation amount.

Ensemble offline delay: 74/74 eligible observed bursts detected; median 5.500s, p95 11.200s. No streaming/network/processing latency was measured.

## Local model registration

Best validation baseline: isolation_forest F1 0.801573. Best validation ML: random_forest F1 0.907124. Ensemble validation F1: 0.901253.
Registered `log-anomaly-selected` version `1`, alias `validated`; detector `random_forest`. The candidate strictly beat the best validation baseline. No production alias was assigned. Registered predictions and flags were loaded back and matched saved output.

The registered detector is a local demo candidate. Its strong known-type score does not overcome the held-out-type failures; do not describe it as a general unknown-incident detector.

## Verification

Final suite: 28 passed, no failures/errors/skips, 23.006s. Ruff check/format passed; dependency metadata and `git diff --check` passed. Third-party MLflow/setuptools/PySpark deprecation warnings remain. The sandboxed PyArrow CPU probe warned but completed its reads successfully.
Independent scikit-learn comparisons matched 88 overall detector metric sets and 240 per-type sets. Verified prediction checksums, flags, row identities, bounds/gaps, threshold selection, fit source/lock hashes and all MLflow artifacts/metrics/registry records. A separate split audit reconstructed all eight chronological scenarios and verified all six type-exclusion fits against saved counts/bounds and exact validation/test keys.
Measured full training invocation: 99.675089s. Metric/bootstrap evaluation: 28.784880s (excludes subsequent report/chart rendering).

## Known limitations and next step

- One fixed synthetic dataset/seed; injected types map closely to features. No real incident data.
- Severe failure on unseen latency/rare-template modes. Selection used known-type validation F1 only.
- Bootstrap block length is a declared assumption; no block-length/seed sensitivity study was run.
- The loader, thresholds and model-selection contract in old streaming code still need updating in Phase C.
- Kafka delivery, late events, duplicate window updates, resource/image compatibility, MLflow artifact serving,
  dashboard behavior, online precision/recall/delay and sustained load remain unmeasured.
- Docker images/manifests were not built/deployed here. Phase D must ask before installing cluster tools.
- The full README and old implementation-plan rewrite remain Phase E work; their legacy claims are marked unverified.

User actions:

1. Review `results/offline_report.md` and `docs/PHASE_B.md`.
2. When ready, say **"continue to Phase C"**. Do not start it automatically.

Open questions: none blocking Phase B. Push only on explicit request.
