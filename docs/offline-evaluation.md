# Offline evaluation

> Phase B fit evidence is preserved. Phase C now exercises local streaming; see
> [the current streaming runbook](local-streaming.md). The historical fit dependency lock is
> `results/offline_environment.lock`; Phase C adds a serving-backend compatibility pin
> without retraining or changing any frozen model/threshold.

This phase uses local Spark MLlib, scikit-learn, and a local MLflow file store.
It does not start Kafka, Docker, an HTTP tracking server, Kubernetes, or AWS.
The measured report is generated at `results/offline_report.md`; the underlying
metrics, split summaries, thresholds and MLflow identifiers are saved separately.

## Run

From the repository root:

```bash
make setup
make lint
make test
# Recreate Phase A data only if the ignored local dataset is absent:
test -f data/raw_logs/synthetic_logs.jsonl || make data
make train
make evaluate
make report
```

`make train` fits all chronological, type-holdout, label-sensitivity and diagnostic
experiments. `make evaluate` uses their saved scores and thresholds, without fitting
or changing the validation-selected settings. `make report` regenerates the tables
and three PNG figures from saved evidence. Avoid regenerating data unnecessarily:
`data/manifest.json` records exactly which dataset was evaluated.

Training uses Spark `local[2]`, 1g driver/executor memory, four shuffle partitions
and UTC. NumPy/OpenMP thread pools are capped at two threads. Runtime dependencies
and dev tools are locked in `uv.lock`; model exports include pinned pip versions.
`mlruns/` and large `results/predictions/` files are saved locally and ignored by Git.
The metrics JSON, generated report, split/threshold/run evidence and charts are
tracked. All fitted components, baseline configurations, predictions and evaluation
metrics are also logged to MLflow. To inspect that file store later without a server:

```bash
bash scripts/local_env.sh mlflow ui --backend-store-uri ./mlruns --host 127.0.0.1 --port 5000
```

Do not run the old README Docker quick start as part of this phase. The streaming
consumer must be updated in Phase C to load the selected artifact/threshold from
`results/training_runs.json`; the old hardcoded alias/experiment lookup is obsolete.

## Experimental design, fixed before inspecting test metrics

- Split on unique `window_start` timestamps, keeping all services at a timestamp in
  the same cohort: train 60%, validation 20%, test 20% of the time span before purging.
  Retain training/validation windows only when they end before the next boundary;
  start the next cohort at least 30 seconds after that boundary. Thus actual window
  intervals have a full 30-second gap, rather than just a 30-second start-time gap.
  No scaling/model fitting occurs before the split. LR standardization is fitted
  internally by Spark on training rows only. Vector assembly is stateless.
- Fixed supervised parameters: LR maxIter=40/regParam=0.01; RF 50 trees/depth 6;
  GBT 30 iterations/depth 3. Seeds are 42. This is a bounded laptop comparison,
  not an exhaustive supervised hyperparameter search. Decision thresholds maximize
  positive-class F1 on validation only; ties choose the highest threshold.
- Three single-feature rules use error rate, p95 latency and rare-template rate.
  Each threshold is chosen on validation. A combined OR rule searches the Cartesian
  product of validation quantiles and predeclared domain boundaries; disabled
  features are allowed. Its ranking score is the maximum scaled margin above the
  selected feature boundaries. The rule encodes known feature semantics; it can
  react to a rare-template feature even when that feature stayed zero in training.
- Rolling z-score tests three features and lookbacks of 10/30/60 prior windows per
  service, selecting configuration and threshold using validation only. It shifts
  before rolling, never uses a future/current value to calculate the history, and
  uses predefined standard-deviation floors. Unlabelled prior test observations
  update its history causally; labels never enter the scoring history. Purged and
  held-out training/validation rows are absent from that history.
- Isolation Forest is fitted without a label argument on all eligible training
  rows, including observed anomaly contamination. It uses 100 trees and chooses
  max_samples from 128/256/512 plus its decision threshold on validation only.
- The soft vote is the unweighted mean of LR/RF/GBT anomaly probabilities. All
  models transform one keyed frame; independent Spark partition IDs are not joined.
  Row identities come from service/window natural keys and are checked on collection.
- Leave one of error_spike, latency_spike, rare_template_burst out of BOTH training
  and validation entirely. Remove any window containing any event in that mode,
  including normal-looking events during its burst. Keep the original test set.
  Repeat all baselines and models. This is a within-generator holdout test, not
  evidence of generalization to real incidents or arbitrary novel anomaly types.
- Repeat all four chronological experiments with majority labels (at least 50%
  anomalous events), refitting models and retuning thresholds on those validation
  labels. These evaluate a different label definition, not the same fitted detector.
- The registration candidate is selected by validation F1 among the three ML
  learners and their ensemble. Register it with alias `validated` only on strict
  improvement over the best validation baseline (including the OR rule). If it
  does not improve, register the actual ensemble under alias `ensemble` as the
  specified fallback, and record that comparison plainly. No production alias is
  assigned. A registry load/predict round trip must match saved scores/flags.

## Metrics and uncertainty

Precision, recall and F1 use anomaly class 1, not Spark's weighted multiclass F1.
PR-AUC is non-interpolated average precision; ROC-AUC uses the continuous scores.
Undefined AUCs are null; zero-denominator precision/recall/F1 is zero. Reports include
row/positive/confusion counts so apparent performance is interpretable.

Use 1,000 bootstrap draws of non-overlapping 300-second time blocks, preserving
all services together within each block. Sample whole blocks with replacement
and calculate 2.5/97.5 percentile bounds. Blocks exceed window/burst lengths but
are a modeling choice; block-length sensitivity has not been measured. AUC
replicates missing a required class are excluded and the valid draw count is
reported. The tied-score weighted metric implementation is tested against
scikit-learn. These intervals describe uncertainty within this synthetic test
period, not uncertainty over all generators, seeds or production workloads.

Per-type metrics restrict to windows containing only the target anomaly type plus
entirely normal control windows; mixed-type and other-anomaly windows are excluded.
Both overall mixed test metrics and these controlled per-type metrics are saved.
Detection delay is burst start to the first flagged containing window's **end**.
Only bursts fully inside the test interval are eligible; undetected bursts remain
explicit misses, not zero/infinite delays hidden inside a mean. This closed-window
availability proxy includes window wait time, but not Spark processing, watermark,
Kafka or network latency. Phase C must measure those online.

## Leakage diagnostic

Run Spark's legacy `randomSplit([0.8, 0.2], seed=42)` once, with row identity fixed
before splitting. Fit the same supervised settings and apply the old 0.5 threshold.
Compare against a matched 80/20 chronological split with the temporal gap and the
same fixed threshold. Thus model settings, train fraction and threshold policy
are matched; test composition still differs. Report signed random-minus-time
metric differences and same-service temporal overlap, even if random split does
not improve the measured score. This is a contamination diagnostic, not a causal
estimate of inflation or a historical claim about the original unmeasured repo.
Do not choose the deployed model using these diagnostic test metrics.

## Evidence and scope

`results/training_runs.json` records settings, split counts/bounds, thresholds,
validation metrics, native component and real voting artifact URIs, model-selection
comparison, registration version/alias and provenance hashes. Saved test files
have SHA-256 checks checked before evaluation. Every experiment/model has a
separate MLflow run; each receives point metrics and CI bounds or a detailed JSON
artifact. JSONL checksum and Phase A feature/metadata identity/counts are verified
before fitting. `results/offline_metrics.json` holds all measured test results.

`results/charts/precision_recall.png`, `metrics_by_model.png` and
`held_out_types.png` are regenerated from saved results. No scores or deployments
are inferred from the architecture/runbook. Synthetic injected labels can be
trivial; best-baseline comparisons and novel-type misses take priority over a
high headline F1. Results here do not establish online throughput or production use.

## Added script inventory and verification

| Entry point | Purpose |
|---|---|
| `training/train_ensemble.py` / `make train` | Run all fits, tune on validation, log artifacts and verify local registry prediction round trip. |
| `training/evaluate.py` / `make evaluate` | Read saved test scores/flags, bootstrap all metrics and log them to existing MLflow runs. |
| `training/report.py` / `make report` | Regenerate measured tables and PNG charts. |
| `training/data.py`, `splits.py` | Verify dataset, attach evaluation-only type/burst metadata and construct/exclude temporal cohorts. |
| `training/baselines.py`, `metrics.py`, `ensemble.py` | Baseline fitting/scoring, uncertainty calculations and actual Spark voting artifact. |
| `scripts/verify_offline_evaluation.py` | Independently compare every saved point metric with scikit-learn; verify prediction hashes/flags, source/lock hashes, validation selection and MLflow artifacts/metrics/registry. |
| `scripts/audit_temporal_splits.py` | Reconstruct chronological cohorts from the verified dataset; match saved bounds/counts and exact validation/test keys, and check held-out types are absent from train/validation. Does not refit or repeat randomSplit. |
| `tests/test_offline_evaluation.py` | Interval-overlap failures, type exclusion, threshold policy, anomaly-class F1, tied-score weighted AUC, whole-block dependence, causal history, detection delay and actual model-artifact round trip. |

After completing train/evaluate/test, run the additional evidence checks:

```bash
bash scripts/local_env.sh python -m scripts.verify_offline_evaluation
bash scripts/local_env.sh python -m scripts.audit_temporal_splits
```

They write `results/offline_validation.json` and `results/split_audit.json`.
The split audit labels its training cohorts as deterministic reconstructions, not
saved original training rows; fit code, source/dataset hashes, bounds/counts and
exact persisted validation/test identities are all checked. Run `--resume` only
for an interrupted run with the same code, lock and dataset; per-scenario timings
are recorded separately from the current invocation's wall-clock duration.

The full generated report remains the quantitative source. Its important limitation
is failure on several held-out anomaly modes despite strong in-distribution scores.
The selected detector is a candidate for a local demo, not an established production
or unknown-incident detector. No streaming performance can be inferred here.
