# Changelog

## Presentation, hygiene and lower-prevalence primary — 2026-12-07

- Ran exactly one new fixed-seed local primary stream with the original models,
  thresholds, rate, duration and resource limits. Chose the lower burst-start probability
  from a documented pre-run window-prevalence expectation; reported actual prevalence.
- Preserved the earlier high-prevalence run, its raw evidence and screenshots; made the
  completed new capture primary and showed always-positive references for both.
- Reworked generated headlines around Random Forest, unseen-type failures and exact
  replay/laptop load findings; applied readable detector names and concise rounding.
- Renamed phase-named artifacts by purpose with a migration/hash record, archived the
  original specification, removed the root diagram PNG, and added Apache-2.0 licensing.
- Updated reproduction paths and CI wording, regenerated plain-English CV bullets,
  verified measured evidence and model integrity, and stopped the local stack.
- No AWS, retraining/threshold tuning, additional live run/load stage or push.

## Phase E — 2026-12-07

- Replaced the legacy README with generated saved-evidence headlines, full uncertainty/
  held-out/leakage/streaming tables, an accurate local-vs-reference Mermaid architecture,
  reproduction commands, real screenshots, limitations and the requested AI disclosure.
- Generated three qualified CV bullets and publication source/output hashes; added
  freshness, smoke/dataset-identity and artifact-free generation safeguards.
- Added an immutable-action/pinned-tool CI definition with a bounded timeout, lint,
  small local Spark tests, real tiny offline train/evaluate/artifact smoke and Helm checks.
  Validated its commands locally; no push or hosted CI execution was performed.
- Made `make report` work from tracked summaries, retained raw-data chart regeneration
  as `make plots`, and added `reports-check` and `ci-smoke` entry points.
- Replaced the aspirational implementation plan with delivered evidence and unproved scope.
- Checked workflow syntax, rendered Mermaid, links, hashes and prior measurements;
  kept smoke evidence separate from published findings. No model/threshold retuning,
  containers, clusters, AWS resources or deployment were introduced in this phase.

## Phase D — 2026-12-07

- Installed approved checksum-pinned project-local Helm/kubeconform; no system install,
  kind cluster, AWS resource or deployment was used.
- Added offline strict schemas with pinned provenance/hashes, a repeatable
  `make validate-manifests` target, rendered manifests and saved/generated reports.
- Linted/rendered every chart across storage, ServiceAccount, HPA and Ingress branches;
  checked all plain Kubernetes manifests and the separate eksctl configuration schema.
- Fixed MLflow PVC conditions, artifact proxying, existing ServiceAccount selection and
  invalid configuration guards; added explicit workload commands, namespaces, arm64
  scheduling, bounded Spark resources and modern Ingress class fields.
- Checked service/Ingress/HPA/storage/RBAC/KEDA references and added storage/invalid-value/
  custom-schema regression tests. All tests ran without skips after tool installation.
- Replaced unsupported deployment/dynamic-allocation wording with validation-only
  claims and documented unresolved Spark/bootstrap/storage/controller prerequisites.
- Preserved offline/streaming measurements and stopped before Phase E; no push.

## Phase C — 2026-12-06

- Ran the full local arm64 Kafka/MLflow/Spark/dashboard stack with digest-pinned bases,
  frozen dependency/jar hashes and explicit CPU/memory limits.
- Imported frozen Phase B model artifacts into a local HTTP-proxied MLflow store;
  fixed SQLAlchemy compatibility for its SQLite backend and preserved the original fit lock.
- Replaced obsolete model lookup/thresholds, unstable serving joins and unreleased
  caches with frozen registered components, validation thresholds and deterministic window identities.
- Added run-isolated finalized append windows with real-time watermark drain and
  unchanged model input columns; regression-tested append/batch parity.
- Captured acknowledged producer events, independent truth, broker append timestamps,
  source offsets, lag, burst delays and exact-input batch replay for measured runs.
- Fixed Kafka callback event identity and result-topic timestamp configuration;
  added bounded deduplicated dashboard state and removed import-time connections.
- Executed the primary measurement, fixed load stages and automated smoke checks;
  recorded weak/negative outcomes and an always-positive sanity reference without retuning.
- Captured actual dashboard/MLflow screenshots and generated saved-data latency/load charts.
- Made resource sampling tolerate exiting one-off containers; added independent
  evidence verification, scoped shutdown and current reproduction documentation.
- No AWS resources, remote deployment, cluster-tool installation or push was performed.

## Phase B — 2026-12-05

- Replaced random window splitting with train/validation/test temporal cohorts and
  a full window-duration gap between actual interval boundaries.
- Added validation-only threshold tuning, three feature rules, a combined OR rule,
  causal per-service rolling z-scores and unsupervised Isolation Forest.
- Retained Spark MLlib LR/RF/GBT and actual soft voting with stable keyed scoring.
- Repeated all models/baselines with each anomaly type absent from training and
  validation, under both any-event and majority labels.
- Added anomaly-class precision/recall/F1, average precision, ROC-AUC, whole-time-block
  bootstrap CIs, per-type results and explicitly offline burst detection delays.
- Ran one legacy Spark randomSplit diagnostic against matched chronological fits;
  preserved signed differences rather than presuming score inflation.
- Fixed MLflow child-run artifact addressing and exported actual component models
  in separately named directories to prevent artifact collisions. Verified native
  artifacts, voting predictions with shuffled input, and registry predictions.
- Saved all measured results, charts, threshold/run provenance and local MLflow runs;
  enabled train/evaluate/report Make targets. Streaming targets remain gated.
- Pinned direct scientific dependencies and pip in the lock; capped local numerical
  thread pools. No containers, AWS resources or remote deployment were used.

## Phase A — 2026-12-05

- Added pinned local Python/Java setup, dependency lock, Ruff, pytest and Make targets.
- Fixed the MLflow/PyArrow pin conflict and included Flask in root dependencies.
- Added pinned setuptools for MLflow's undeclared legacy `pkg_resources` import,
  checked by a runtime import regression test.
- Added `--seed` (default 42) to offline/live generation; all random fields and IDs
  use a local seeded RNG. Explicit synthetic event time/rate replaces wall-clock
  timestamps in offline generation. Live runs log their start time for replay.
- Recorded anomaly type, burst ID and event ID for reproducibility and later evaluation.
- Corrected error-message/structured-status disagreement in the synthetic generator.
- Removed duplicate `status_5xx_rate` from aggregation and `FEATURE_COLUMNS`.
  `error_rate` retains HTTP 5xx semantics. Models trained on the old schema must
  be retrained; no replacement model has been trained in Phase A.
- Replaced exact distinct aggregation with streaming-compatible exact template sets.
- Preserved any-event labels and added auxiliary fraction/majority labels, excluded
  from model inputs, with boundary and real batch/stream parity tests.
- Added explicit local Spark worker/memory/UTC settings and dataset manifest/evidence.
- Removed the tracked `.DS_Store` and ignored macOS metadata and generated artifacts.
- Applied Ruff import/format cleanup across Python files; deferred training/serving
  algorithm changes to their specified phases. See `docs/AUDIT.md`.
