# Reproduce Phase A locally

Only setup, offline data generation, and feature tests are available in this phase.
See `AUDIT.md` for script inventory, dataset choices and issues deferred to later
phases, and `../PROGRESS.md` for the current checkpoint.

From the repository root:

```bash
make setup
make lint
make test
make data
bash scripts/local_env.sh python -m scripts.phase_a_report
```

Setup uses the installed `uv` CLI, curl, tar and shasum. It creates `.venv/` with
Python 3.11.15 and a frozen dependency lock, and downloads checksum-verified
Temurin Java 17.0.17+10 into `.tools/`. Both directories are ignored. No global
Python/JDK replacement, Docker, Kafka, MLflow server, AWS or Kubernetes is needed.
All dependencies used by this phase are pinned in `pyproject.toml` and `uv.lock`.
The setup was performed with uv 0.11.26; running `make setup` again uses the lock.

`make data` defaults to 200,000 events, seed 42, burst-start probability 0.002 per
event, synthetic time at 2 events/second from 2025-01-01 UTC. Explicit overrides:

```bash
make data N_EVENTS=200000 SEED=42 ANOMALY_PROB=0.002 EVENT_RATE=2
```

These settings are recorded in `data/manifest.json`. Raw events live at
`data/raw_logs/synthetic_logs.jsonl`; the service/window feature table is
`data/window_features.parquet`. Both large outputs are git-ignored. The manifest
and `results/phase_a_metrics.json` hold actual measured counts and timings.
`python -m scripts.phase_a_report` (through the local environment wrapper) checks the raw SHA-256 against saved evidence and prints the results.
Regenerating the dataset overwrites these outputs; it never trains a model.

`make test` now saves `results/phase_b_tests.xml`; the original Phase A XML is retained as historical evidence. The suite uses small fixtures,
including a real file-backed Spark stream processed in multiple microbatches;
Kafka is not needed. The live producer's event payloads are checked against the
offline generator with a fake Kafka client, not a running broker. Spark binds
local loopback sockets; a restrictive agent sandbox may need local execution
permission. No sandbox failure is treated as a passing test.

Spark is limited to two local workers, 1 GiB configured driver/executor memory,
four shuffle partitions and UTC. No containers are started, so none need stopping.
`make train`, `make evaluate` and `make report` now run Phase B workflows.
`make up` and `make stream-demo` remain gated until Phase C is authorized. `make down` is available
for the project-local Compose stack, without removing persistent volumes.

The default label is any anomalous event in a service/window. The feature table
also retains the fraction and an at-least-half label for Phase B sensitivity
analysis; these metadata are excluded from the feature vector. No model accuracy,
precision, recall, throughput or deployment claims follow from this phase.
