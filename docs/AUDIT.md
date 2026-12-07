# Phase A repository audit

> Historical snapshot at the Phase A checkpoint. Phase B has since replaced the
> legacy training/evaluation path, fixed splitting/metrics/row alignment/artifact
> registration, and measured offline comparisons. See [the current runbook](offline-evaluation.md)
> and [saved results](../results/offline_report.md). Phase C has now exercised the
> local Docker path; see [its runbook](local-streaming.md) and [measured streaming report](../results/streaming_report.md).
> Cloud/manifests remain unvalidated. Deferred observations below describe the historical snapshot.

Audit date: 2026-12-05. `archive/LOG_ANOMALY_SPEC.md` records the original scope; the original
implementation plan/runbook describe intentions, not evidence of deployment.
All work in this phase runs on the local Mac. No AWS commands, remote Kubernetes
commands, model training, or Docker services were run.

## Script inventory and invocation

Run commands from the repository root, after `make setup`. `bash
scripts/local_env.sh` supplies the project Python/Java environment. Module invocation
avoids relying on the working directory being a source subdirectory.

| Script/module | Intended invocation or consumer | Audit outcome |
|---|---|---|
| `ingestion/log_producer.py` | `bash scripts/local_env.sh python -m ingestion.log_producer --seed 42 --rate 20 --duration 60` (needs Kafka; Phase C) | Seeded local RNG, deterministic IDs, explicit event time/rate, burst/type metadata and duration added. Kafka import is lazy so offline generation needs no broker. Live delivery has only been tested with a fake producer. |
| `ingestion/lag_consumer.py` | `bash scripts/local_env.sh python -m ingestion.lag_consumer` (needs Kafka; Phase C/D) | Not run against Kafka. Validation assumes a JSON object: arrays/scalars can crash `.keys()`. Auto-commit plus asynchronous sends can lose records on failure; no delivery/retry guarantees measured. |
| `feature_engineering/build_training_data.py` | `make data`, or `bash scripts/local_env.sh python -m feature_engineering.build_training_data --help` | Now writes JSONL, actual Spark Parquet features, manifest and saved Phase A evidence. Previously documented Parquet but wrote only JSONL; wall-clock timestamps concentrated the tight-loop output. |
| `feature_engineering/features.py` | Imported by dataset/training/streaming; `make test` | Removed duplicate `status_5xx_rate`; kept status-based `error_rate`. Replaced streaming-unsupported `countDistinct` with exact `size(collect_set(...))`. Hand-calculated and actual streaming fixtures verify features/labels. |
| `feature_engineering/spark.py` (new) | Shared local Spark factory | Pins local workers, memory, shuffle partitions and UTC; disables UI; binds driver to loopback. Not a remote-cluster launcher. |
| `training/train_ensemble.py` | Legacy: `bash scripts/local_env.sh spark-submit --master 'local[2]' --driver-memory 1g --executor-memory 1g training/train_ensemble.py --input data/raw_logs/synthetic_logs.jsonl` | **Do not use for results yet.** Random split leaks overlapping windows; no validation/tuning/baselines/CIs/type holdout. Registry URI incorrectly uses parent run although artifacts belong to child runs. F1 is weighted multiclass F1, not anomaly-class F1. Model selection uses test F1. Separate `monotonically_increasing_id()` calls are not a reliable cross-plan row key. Fix in Phase B. No training performed. |
| `streaming_inference/streaming_pipeline_verify.py` | `bash scripts/local_env.sh spark-submit streaming_inference/streaming_pipeline_verify.py` (needs Kafka connector; Phase C) | Removed the deleted feature selection. Legacy docstring names a nonexistent script/argument; its entry point still runs indefinitely and is not an automated end-to-end assertion. Phase C must replace/extend it. |
| `streaming_inference/streaming_pipeline_infer.py` | Spark submit / Compose (Kafka + trained model; Phase C) | Latest-parent-run search does not filter successful runs or use registry alias as README claims. Threshold is fixed at 0.5; cached batches are never released. Updated windows create repeated window outputs; ground truth and publication timings are absent from sink payload. Full inference untested. |
| `dashboard/app.py` | `bash scripts/local_env.sh python -m dashboard.app`, or its gunicorn container | Import starts a Kafka thread, making isolated imports/test clients connect unexpectedly. Buffer counts repeated updates as separate windows. Promised charts/consumer lag are absent. No browser/health/Kafka integration checked in Phase A. |
| `scripts/setup.sh` (new) | `make setup` | Frozen `uv.lock`, CPython 3.11.15 and checksum-verified Temurin 17.0.17+10 in `.tools/`; no system install. Supports macOS arm64 and Linux arm64/x64. Needs `uv`, `curl`, `tar`, `shasum`, make and initial Internet access. |
| `scripts/local_env.sh` (new) | Prefixes all Python/Spark/ruff/pytest commands | Chooses local virtualenv/JDK and explicitly sets driver/executor memory before JVM launch. No services start. |
| `scripts/dataset_report.py` (new) | `make report` | Reads saved evidence, checks it matches the manifest, verifies the raw file checksum and prints measured dataset statistics. No classifier scores are inferred. |
| `tests/conftest.py`, `tests/test_features.py`, `tests/test_generation.py`, `tests/test_environment.py` (new) | `make test` | Local Spark session; hand-built features, label boundaries, real file-stream parity, complete-payload seed/byte reproducibility, fake live/offline parity, input validation, persisted manifest integrity, macOS ignore behavior and MLflow runtime import compatibility. No external services. |

The `Makefile` also exposes `train`, `evaluate`, `up`, `down`, `stream-demo` and
`report`. Later-phase work is explicitly gated: train/evaluate/up/stream-demo fail
with an explanatory message until implemented in their authorized phases. `down`
stops only the named local Compose project; it does not delete volumes.

## Setup and resource findings

- Existing dependency pins were inconsistent: MLflow 2.14.1 requires PyArrow `<16`,
  while the repo pinned 16.1.0. Corrected to 15.0.2. Root requirements now include
  Flask, matching the project dependencies. Direct dependencies are exact pins;
  `uv.lock` pins their resolved transitive dependencies. Dev tools are pinned too.
- A runtime import check also exposed MLflow's undeclared `pkg_resources` dependency
  in a clean uv environment. Pinned setuptools 75.6.0 supplies it; a regression
  test checks MLflow and its Spark integration import successfully.
- Host default Python is 3.14; use the pinned 3.11 environment for Spark 3.5.1.
  There was no system Java runtime; a project-local arm64 Java 17 was downloaded
  and checksum-verified. `make setup` does not install helm, kind or kubeconform.
- Spark uses `local[2]`, driver/executor memory `1g`, four shuffle partitions and UTC
  across dataset generation, training and streaming entry points. In local mode
  the executor runs in the driver JVM; these are configurations, not a measurement
  of process RSS or a separate two-JVM allocation. No Docker services were needed.
- The sandbox blocks Spark's local gateway sockets. Running Spark checks/data with
  permission for local process/socket access succeeds or fails on their actual
  output; a sandbox launch failure is not counted as a passing test.

## Dataset and label decisions

All randomness, identifiers and timestamps derive from the seed and generator
settings. Offline and live generation share `iter_log_events`. The live CLI uses
current UTC as its default start; repeat it with the logged `--start-time` to replay
identical payloads. Changing event rate changes event-time window distributions.
Anomaly transition probability is **per event while not in a burst**, not an event
positive rate. Burst durations are 20–60 events; at the saved 2 events/second they
span 10–30 seconds. The chosen 0.002 start probability avoids the dense burst
injection of the previous 0.02 default; this is a documented dataset choice, not
model tuning. The lower-level source remains configurable. Type selection is
uniform among the three existing anomaly modes. No classification performance
has been measured, and labels can still be easy to recover from injected signals.

The fixed synthetic start is 2025-01-01 UTC, unrelated to the date of execution.
The JSONL manifest records actual counts per anomaly type (anomalous events,
including normal-looking events inside a burst), burst counts, raw SHA-256,
event count/rate, generator/source versions, source/lock hashes, runtime, features,
and window statistics. Large JSONL/Parquet files are ignored; the small manifest
and saved results are tracked. JSONL bytes are reproducible for fixed settings and
runtime; Parquet physical bytes are not promised to be identical across runs.

Windows group by service, span 30 seconds and slide every 10 seconds; intervals
include their start and exclude their end. Every event participates in overlapping
windows. The default label is positive when **any** event is marked anomalous.
Missing ground truth is treated as false by the existing aggregation. All events
inside a burst, including normal-looking ones, are marked anomalous by generator
intent. `anomalous_event_count`, `anomaly_fraction` and `label_majority` preserve
label information for later sensitivity checks; none is a model input. The majority
label includes the exactly-50% boundary. `error_rate` continues to mean the fraction
of HTTP status codes at least 500, not ERROR-level messages. All old models need
retraining because the duplicate input column was removed.

Exact template sets are supported in streaming. With this finite synthetic
vocabulary and event-time watermark they are appropriate for the fixture/local
experiment. Arbitrary production template cardinality has not been assessed.
Batch/stream parity concerns equal on-time input events; behavior under late-data
watermark drops and Kafka failures remains for Phase C.

## Deferred work and unverified claims

- Phase B: chronological splits with gaps, label-class metrics, baselines and
  validation tuning, type holdouts, block bootstrap, detection delay, leakage
  comparison, MLflow artifact/registry fixes and model registration evidence.
- Phase C: build/run Docker Compose; verify all used images support arm64, pin
  Docker base images to patch versions/digests, bound all service resources, check
  Spark/Kafka connector dependency closure, Kafka advertised listeners and MLflow
  artifact accessibility from both host and containers. Existing `python:3.11-slim`
  tags are not immutable pins. No container image compatibility/build claim is made.
  The original Compose comment references nonexistent `docker/README.md`.
- Phase C: delivery accounting, online ground truth, repeated window update semantics,
  dashboard behavior/screenshots, sustained load/latency and automated smoke checks.
- Phase D: chart/schema validation only; current EKS/KEDA manifests and runbook are
  untested intentions. No AWS resources exist as a result of this work. Ask before
  installing helm, kind or kubeconform. No cluster tooling was installed here.
- Phase E: rewrite README/implementation plan and CI using saved measured results.
  The README's old quick-start paths/claims are superseded by the Phase A runbook.
  Its registry-alias, production deployment and results wording must not be treated
  as verified. No precision target or deployment outcome has been established.
