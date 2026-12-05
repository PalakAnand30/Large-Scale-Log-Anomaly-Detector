# Progress

Last checkpoint: 2026-12-05 — Phase A complete. Stop here and wait for the user's
explicit **"continue to Phase B"**. No push is authorized. No AWS resources,
remote Kubernetes commands, model training, or Docker services were used.

## Phase checklist

- [x] Read the full specification, README, both existing docs and all original Python files.
- [x] Audit every script and record broken/unverified behavior in `docs/AUDIT.md`.
- [x] Add pinned dependencies/lock, project-local runtime, Ruff, pytest and all required Make targets.
- [x] Add seed 42 defaults and deterministic complete payloads, timestamps and identifiers.
- [x] Remove duplicate `status_5xx_rate`; preserve status-based `error_rate`.
- [x] Remove tracked `.DS_Store` and ignore metadata/large generated artifacts.
- [x] Generate the requested offline dataset, Spark feature table and complete manifest.
- [x] Test hand-built features, labels, real batch/stream parity and seed reproducibility.
- [x] Run final lint/tests and independently verify persisted artifacts.
- [x] Record this checkpoint and include it in a conventional local Phase A commit.
- [ ] Phase B: honest offline evaluation — not started.
- [ ] Phase C: local Docker streaming measurements — not started.
- [ ] Phase D: manifest validation — not started.
- [ ] Phase E: evidence-backed README, CI and CV bullets — not started.

## What changed and why

- `docs/AUDIT.md` lists every entry point and distinguishes verified behavior from
  planned training, serving and deployment behavior. `docs/PHASE_A.md` is the
  current reproduction runbook; the old README workflow is explicitly marked
  unverified pending its Phase E rewrite. `CHANGELOG.md` records schema changes.
- `pyproject.toml`, `uv.lock`, `.python-version`, `scripts/setup.sh` and
  `scripts/local_env.sh` create a frozen CPython 3.11.15 environment and locally
  downloaded/checksum-verified arm64 Temurin Java 17.0.17+10. No system packages or
  cluster tools were installed. Setup used uv 0.11.26.
- Fixed the incompatible MLflow/PyArrow pins (PyArrow 15.0.2), added Flask to root
  requirements, and pinned setuptools 75.6.0 for MLflow's undeclared legacy
  `pkg_resources` import. Actual MLflow/Spark integration import is regression-tested.
- Shared seeded event generation removes wall-clock/UUID nondeterminism from
  offline files. Live runs log their start timestamp and can replay it explicitly.
  Event IDs, anomaly type and burst IDs preserve ground truth for later evaluation.
  Error message status and structured status now agree.
- `countDistinct` was replaced with exact template sets so the shared feature
  function works in an actual Spark stream. Auxiliary fraction/majority labels are
  retained outside `FEATURE_COLUMNS` for later sensitivity evaluation.
- Shared local Spark configuration: local[2], driver/executor 1g, four shuffle
  partitions, UTC and no Spark UI. Local mode uses a driver JVM, not a measured
  allocation of separate driver/executor JVMs. No Docker services need stopping.
- `make train/evaluate/up/stream-demo` fail explicitly until their later phases are
  authorized. `make down` targets only the local Compose project, without deleting
  volumes. No unsafe legacy training is exposed as a passing evaluation target.

## Dataset decisions

Seed 42; 200,000 events; 2 events/second
of synthetic time starting at 2025-01-01T00:00:00+00:00.
Anomaly burst-start probability 0.002 per normal-state event;
burst duration remains 20–60 events. This probability is a dataset design choice,
not a measured positive rate or model tuning. The previous offline default was
0.02; the reduced setting and explicit event clock avoid dense bursts and the
original tight-loop timestamp collapse. All generation settings are in the manifest.
No model-performance claims follow from these choices.

Window label: any marked event in a service/window. All events during an injected
burst are marked, even normal-looking ones. The stricter auxiliary label uses at
least half anomalous events. Missing ground truth remains false. Labels and all
anomaly metadata are excluded from model inputs. Every previously trained model
needs retraining after duplicate-feature removal.

## Measured Phase A results

Source: `data/manifest.json`, `results/phase_a_metrics.json`,
`results/phase_a_tests.xml` and `results/phase_a_validation.json`.

| Measurement | Actual result |
|---|---:|
| Raw events | 200,000 |
| Normal events | 186,352 |
| Error-spike events | 5,108 |
| Latency-spike events | 4,273 |
| Rare-template-burst events | 4,267 |
| Service/window rows | 50,010 |
| Any-event positives | 7,648 (15.292941%) |
| At-least-half positives | 3,292 (6.582683%) |
| Raw file bytes | 54,591,295 |
| Event generation seconds | 1.776968 |
| Generation + Spark seconds | 8.961417 |
| Final tests | 18 passed; no failures, errors or skips |
| Final pytest suite seconds | 10.217 |

Dataset SHA-256: `ec2d3bfb9f7da7bd35c6c9cafe271c153526e71810aa8b23e4288daed258f1fb`.

The full dataset was regenerated after correcting the dependency lock; its raw hash
and window/label totals matched the earlier generation. Final raw type/event counts
and SHA-256 were independently reread from JSONL. Saved Parquet window and label
totals were independently checked with PyArrow, and source/lock hashes matched.
`make report` verified the manifest/evidence and raw checksum.

Validation commands: `make setup`, `make lint`, `make test`, `make data`,
`make report`, `uv pip check`, `git diff --check`; dry-run inspected all Make targets.
Ruff check and format check passed. Final tests had one third-party MLflow
`pkg_resources` deprecation warning. Initial sandbox-only Spark gateway launch
failures were resolved by granting local socket/process access, not by skipping
Spark tests. PyArrow's independent readback emitted sandbox CPU-cache probe
warnings but completed with matching data. No classification or online throughput
metrics were calculated. Logs are kept locally under ignored `results/logs/`.

## Known issues and next step

Phase B must fix chronological splitting/gaps, weighted F1 reporting, test-driven
model selection, unsafe ensemble join keys and parent/child MLflow artifact URI
mismatch before producing results. It must implement the specified baselines,
validation-only tuning, type holdouts, block bootstrap and leakage comparison.
Synthetic patterns may be trivial; the comparison must establish any ML benefit.
Phase C must check delivery, late data/window updates, MLflow artifacts, dashboard
and all Docker resource/image compatibility pins. Images were not built or used
in Phase A; their compatibility and deployment remain unverified. Phase D must
validate manifests without AWS and ask before installing helm/kind/kubeconform.
The full deferred issue list is in `docs/AUDIT.md`.

User actions:

1. Optionally review `docs/AUDIT.md` and run `make report`.
2. When ready, say **"continue to Phase B"**. Do not start it automatically.

Open questions: none blocking Phase A. The saved dataset choices are explicit and
can be revised on request; evaluation has not begun. Push only on explicit request.
