# Local streaming measurements

The local stack runs Kafka, MLflow, Spark inference, the dashboard, and the paced
producer/collector in Docker Compose on the local Mac. It creates no AWS resources,
installs no cluster tools, and does not execute the EKS runbook.

Measured results are generated in `results/streaming_report.md`; full evidence and
experiment settings are in `results/streaming_metrics.json`. Offline-trained models and
validation-selected thresholds remain frozen. No model is fitted or tuned online.

## Run locally

Prerequisites: Docker Desktop running, and the offline model artifacts available
in the local `mlruns/` store. If cloning into a fresh machine/folder, reproduce
the dataset and offline evaluation first; large datasets/model stores are intentionally not in Git.

```bash
make setup
make up
make stream-demo
```

`make up` verifies/exports the frozen Offline-trained models, builds the digest-pinned arm64
runtime, and starts this project's stack. `make stream-demo` runs the automated
end-to-end smoke check: paced events → Kafka → shared Spark windows → frozen
MLflow models → broker-timestamped results → independent ground-truth checks and
batch replay. It also checks dashboard/MLflow readiness and saves all evidence.
The default smoke input uses seed 915, 10 events/s for 40 seconds, with a burst
start probability of 0.02. It waits for tail windows to finalize; total command
time therefore exceeds the production duration. It asserts delivery and feature/
prediction correctness, not an accuracy target.

Run the full primary measurement and load stages explicitly:

```bash
docker compose -f docker/docker-compose.yml -p log-anomaly run --rm runner \
  python -m streaming_inference.streaming_pipeline_verify --mode primary \
  --rate 50 --duration 600 --seed 2026 \
  --anomaly-prob 0.00011408346303826989

docker compose -f docker/docker-compose.yml -p log-anomaly run --rm runner \
  python -m streaming_inference.streaming_pipeline_verify --mode load --rate 1000 --duration 90 --seed 777

docker compose -f docker/docker-compose.yml -p log-anomaly run --rm runner \
  python -m streaming_inference.streaming_pipeline_verify --mode load --rate 2000 --duration 90 --seed 778

docker compose -f docker/docker-compose.yml -p log-anomaly run --rm runner \
  python -m streaming_inference.streaming_pipeline_verify --mode load --rate 3000 --duration 90 --seed 779

bash scripts/local_env.sh python -m scripts.capture_streaming
bash scripts/local_env.sh python -m streaming_inference.report
make lint
make test
bash scripts/local_env.sh python -m scripts.verify_streaming_evidence
bash scripts/local_env.sh python -m scripts.publish_streaming_evidence
make down
```

The primary uses seed 2026, 50 events/s for 600 seconds (30,000 events), and a
burst-start probability of 0.00011408346303826989 per normal-state event. The probability is selected by the stationary renewal-model expectation in
`results/stream_prevalence_plan.json` to match the offline test positive-window rate
in expectation. Actual single-seed prevalence and partial-window behavior are measured,
not assumed to match. Models and thresholds are unchanged. The earlier 0.002 capture
is preserved in `results/earlier_streaming_metrics.json` and its original raw run directory. Load stages use the same model,
feature, watermark, trigger and admission settings. They need their own drain time.
Raw files and partial/failed probe attempts are retained under `results/streaming/`.
The final report selects the completed primary and lists all attempts; failed
probes are never silently presented as successful measurements.

Open the dashboard at `http://127.0.0.1:8080/` and MLflow at
`http://127.0.0.1:5050/`. A dashboard URL can filter `?run_id=<saved-run-id>` to
show one experiment. `make down` stops/removes only this Compose project and
retains its Kafka/MLflow volumes. No containers should be left running between
phases. It does not delete unrelated containers/images or persistent volumes.

## Resources and reproducibility

- Python 3.11.15 and Temurin Java 17.0.17+10 images are pinned by multi-architecture
  manifest digest. Apache Kafka 3.7.2 is digest-pinned. Compose selects linux/arm64.
- `docker/requirements.lock` exports exact runtime pins/hashes from `uv.lock`.
  Build tools pip/setuptools/wheel are explicitly pinned. `docker/kafka-jars.lock.json`
  pins/validates the Kafka SQL connector, token provider, client and pool jar hashes.
- The canonical image is built with `docker/Dockerfile.runtime`; the older standalone
  Dockerfiles are historical and are not the tested Phase C build path.
- Spark uses local[2], 1 GiB driver/executor configuration, four shuffle partitions,
  UTC, a 10-second processing trigger, a 5-second event-time watermark, and at most
  20,000 source offsets per trigger. The Spark container is limited to 2 GiB/2 CPUs.
- Kafka is limited to 1 GiB/1.5 CPUs (512 MiB JVM heap); MLflow to 768 MiB/1 CPU;
  dashboard to 256 MiB/0.5 CPU; the measurement runner to 1.5 GiB/2 CPUs. The
  short-lived bootstrap is limited to 512 MiB. This fits within the recorded Docker
  VM allocation; `results/docker_environment.json` records actual host/VM resources.
- Containers bind the project source directories read-only for local development;
  the actual source/lock/Compose hashes and image identities are recorded in evidence.
  The model bundle is read-only and every native/model file is checksum-verified.
- `scripts/monitor_docker.py` samples only this project's running containers.
  Reported sampled memory is Docker working-set usage, not whole-host RAM or a
  guaranteed instantaneous peak. Background local verification/IDE activity was not
  isolated from the benchmark; these are observed laptop results.

## Integration fixes exercised here

1. Replaced stale experiment/run-path lookup and threshold 0.5 with the frozen
   validation-selected model and actual ensemble artifacts from Phase B.
2. Imported those artifacts into a local SQLite-backed MLflow server using HTTP
   artifact proxying. This avoids leaking absolute Mac artifact paths into containers.
   Both selected and ensemble aliases resolve to the imported frozen artifacts.
3. Pinned SQLAlchemy 2.0.36: the previously resolved version removed an internal API
   imported by MLflow 2.14.1's SQL backend. Phase B used the file store and did not
   exercise that backend. `results/offline_environment.lock` preserves the actual
   historical fit lock, while Phase C records its own current runtime lock.
4. Replaced the old unconstrained/mutable Compose setup with verified arm64 images,
   limits, localhost-only exposed ports, topic/model bootstrap and health checks.
5. Finalized each window via append output after its watermark instead of treating
   every partial update as a separate detection. Grouping includes experiment ID,
   so sequential experiments cannot mix labels/features in a service/window.
6. Added optional grouping/timestamp metadata to the shared feature function without
   changing `FEATURE_COLUMNS` or default offline calculations. Tests verify finalized
   append results, run isolation and batch/stream parity.
7. Removed unstable row-ID joins and batch-cache leaks from serving. Native models
   transform the same frame; the cached foreachBatch input is released in `finally`.
8. Added acknowledgement logging, source-offset accounting, independent producer
   ground truth, deterministic output keys and duplicate handling. An early probe
   caught kafka-python's prepended callback arguments; an explicit identity closure
   fixed it and an out-of-order completion test protects it.
9. Set the result topic to broker `LogAppendTime` on both creation and idempotent
   bootstrap. The collector rejects records using producer-created timestamps.
10. Made resource sampling tolerate one-off containers disappearing between `docker ps` and
    `docker stats`; existing samples span the primary and all three load stages.
11. Removed Kafka connections at dashboard import, added a bounded keyed store,
    readiness tied to assignment, experiment filtering and safe DOM text rendering.

Connector checksum preparation used the project certificate bundle because system
Python lacked a working CA store; certificate verification remained enabled.

No retraining, accuracy-target adjustment or test-based threshold change was used
as a streaming integration fix. All captured events are replayed through batch
features and the same frozen models for the primary/smoke integrity checks.

## What the measurements mean

Accuracy uses unique finalized service/windows, labelled independently from the
producer's saved events using the any-anomalous-event rule. Ground-truth window
counts and labels must match emitted results. Each event belongs to three sliding
windows; that overlap is not counted as three input events or three independent
requests. Failed/missing windows are reported, not silently removed from a passing
headline run. The dashboard deduplicates deterministic window identities.

End-to-end latency is actual event UTC timestamp → Kafka broker append timestamp
of the **first finalized containing window**. The producer, broker, inference and
collector run on the same Docker VM clock. This includes window/watermark/trigger
waiting and processing; it is not model-only latency. Collector arrival times are
retained separately. Negative event/result delays fail the measurement.

After production stops, a separate heartbeat service advances real event time.
It participates in watermark advancement but is excluded from scored records,
truth metrics and primary event counts. No future timestamps are injected to make
tail results appear faster. Burst delay uses first flagged containing window's
broker append time minus observed burst start. Missed bursts remain explicit;
median/p95 delays condition on detection. Edge bursts reflect the captured event
interval, which may stop before a random burst's intended full duration.

Online/offline comparisons use the exact same frozen models but different datasets.
The offline generator ran at 2 events/s; primary production runs at 50 with a lower burst-start probability chosen before the rerun. Burst
length is still 20–60 events, so its duration in seconds and prevalence of any-event
window labels change sharply. High online positive prevalence can make an
always-positive detector look strong. Read the saved prevalence and baseline
comparisons; do not interpret a score change as a serving-quality improvement.
The exact-input batch replay distinguishes distribution effects from feature or
prediction drift. No online confidence interval or multi-seed study is claimed. The report also computes
an always-positive sanity reference from saved labels; it does not use that post-hoc
reference to retune or reselect a model. Several bursts can share a window; a burst
hit means a flagged window overlaps its events, not causal attribution to that burst.

Load stability uses broker log-end offsets minus Spark checkpointed source end
offsets, rather than Kafka committed consumer-group offsets. Exclude initial warm-up,
then regress minimum lag per trigger bucket to account for normal batching sawtooth.
A stage is stable only if achieved offered rate reaches 95% of target and envelope
lag growth is at most 5% of target. The report states the highest tested stable
rate, stage duration and any failed stage. The 20,000-offset/10-second admission
cap is part of the measured setup; this is not a hardware maximum or production claim.

## Saved evidence and screenshots

Each run directory contains a manifest, actual sent JSONL, Kafka acknowledgements
with event/partition/offset identities, results with broker/collector timestamps,
source-lag samples, and a summary with checksums. Primary/smoke runs also save exact
batch replay comparisons. Primary evidence and metrics are logged to the local
MLflow server. Spark batch progress and resource samples are retained alongside
these files. Large files remain ignored; small manifests, measured summaries,
validation output, charts and screenshots are tracked.

`scripts/verify_streaming_evidence.py` checks file hashes, regenerated seeded payload fields,
acknowledgement identities, independent ground-truth counts, scikit-learn precision/
recall/F1, broker-derived latency quantiles, frozen model hashes, replay equivalence,
PNG integrity and the final JUnit result. It runs after screenshots/report generation.

Screenshots are captured from the running local services using a separate headless
Chrome profile, with no changes to the user's browser profile. They show the real
saved primary dashboard and MLflow run; they are not mockups. If regenerating
manually, open the filtered primary dashboard and the primary run ID recorded in
`streaming_metrics.json`, wait for data/metrics to load, then save full-window PNGs
at least 1000×600 into `docs/images/earlier_dashboard.png` and
`docs/images/earlier_mlflow.png`.

Kubernetes artifacts are validated locally only; no AWS deployment is part of this project.


## Script entry points added in this phase

| Entry point | Purpose |
|---|---|
| `scripts/prepare_serving.py` | Export/checksum the frozen Phase B model bundle without training. |
| `streaming_inference/bootstrap.py` | Idempotent local topics, broker timestamp configuration, HTTP model import and aliases. |
| `streaming_inference/streaming_pipeline_infer.py` | Finalized shared windows, frozen native model scoring, Kafka sink and progress evidence. |
| `streaming_inference/streaming_pipeline_verify.py` | CLI entry point for smoke, primary and load runs. |
| `streaming_inference/common.py`, `experiment.py` | Run identity, actual clocks, producer/collector/lag capture, independent truth and batch replay. |
| `streaming_inference/report.py` | Saved-data tables, always-positive reference, latency and load charts. |
| `scripts/run_load_tests.sh` | The three fixed sequential load stages and their exit statuses. |
| `scripts/monitor_docker.py` | Scoped container resource sampling, tolerant of completed one-off containers. |
| `scripts/capture_streaming.py` | Actual dashboard/MLflow screenshots in isolated headless Chrome profiles. |
| `scripts/verify_streaming_evidence.py` | Independent evidence, metric, latency, artifact, screenshot and JUnit checks. |
| `scripts/publish_streaming_evidence.py` | Attach final reports and limitations to the existing local measurement run. |
| `scripts/stop_local_stack.py` / `make down` | Stop only this project, retain volumes, verify stopped state and save shutdown evidence. |
| `tests/test_streaming.py` | Append output, group isolation, schema stability, dedup/readiness, latency truth, lag criterion and callback identity regressions. |
