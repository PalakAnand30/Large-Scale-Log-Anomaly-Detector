# Progress

Last checkpoint: 2026-12-07 — **Phase D complete**. Stop here and wait for
**"continue to Phase E"**. Push only on explicit request.

The user approved project-local Helm/kubeconform installation on 2026-12-07.
Checksum-verified Helm 3.16.4 and kubeconform 0.6.7 are in ignored `.tools/bin`.
No system tools were installed. No AWS, remote cluster, kind deployment or container
startup occurred in Phase D. The Phase C Compose stack remains stopped; volumes and
raw measurement evidence are retained. A read-only scoped Compose `ps` check returned
no running project containers at this checkpoint. Saved evidence/source/schema/JUnit
hashes and complete chart/manifest coverage were independently verified.
This checkpoint belongs to the local Phase D commit.

## Phase checklist

- [x] Phase A: reproducible data, feature fixes and audit (`af49e08`).
- [x] Phase B: honest chronological evaluation and held-out types (`99ecacb`).
- [x] Phase C: measured bounded local Docker streaming, screenshots and shutdown (`121b3cb`).
- [x] Phase D: all charts linted/rendered and all manifests schema checked locally.
- [x] Regression tests, saved validation evidence, README wording and reference runbook.
- [ ] Phase E: full README/CI/CV/implementation-plan rewrite — wait for authorization.

## Phase D results and decisions

- `7` strict Helm lint/template profiles across all charts, covering default
  Spark, dashboard HPA vs Ingress/fixed replicas, all MLflow SQLite/Postgres × local/S3
  pairs, existing ServiceAccount and MLflow Ingress branches.
- `28` Kubernetes documents validated across profiles and plain manifests
  (profile repeats counted separately), with no invalid/errors/skips. The eksctl
  ClusterConfig passed its separate configuration schema; it is not an API resource.
- Pinned offline Kubernetes 1.30.0 strict fixtures, Spark Operator 2.0.0/KEDA 2.16.0
  CRD schemas and eksctl 0.194.0 schema, with upstream/source/fixture hashes. These are
  archived compatibility fixtures, not claims of current EKS support.
- Cross-resource checks cover Service selectors, Ingress/HPA targets, PVC links,
  Spark RBAC subjects and KEDA namespace/target/topic/group/broker consistency.
- Fixed MLflow local-artifact persistence with Postgres, artifact proxy settings,
  existing ServiceAccount selection and guards for invalid stores/missing inputs/
  unsafe local replicas. Added explicit commands, arm64 selectors, versioned unpublished
  image examples, Spark CPU/memory bounds, namespaces and correct MLflow service DNS.
- Corrected unsupported KEDA/Spark dynamic-allocation claims; optional Ingress defaults
  off. Replaced the purported exact cloud procedure with a reference deployment checklist
  and explicit untested prerequisites. README now says manifests/runbook validated
  locally; not deployed to AWS.
- Final suite: 46 passed, 0 failures, 0 errors, 0 skipped,
  23.099 seconds. Three third-party warnings remain. Ruff lint/format passed.
  The previously skipped validator tests now ran, including negative CRD field tests.

Evidence: `results/manifests_validation.json`, generated `results/manifests_report.md`,
rendered `results/manifests/*.yaml`, `results/phase_d_tests.xml`, `validation/schema_sources.json`.
Reproduce: `make validate-manifests`, `make lint`, `make test`. Runbook: `docs/PHASE_D.md`.
For a new checkout obtain installation permission as specified; use the project-pinned
Python command documented there. The host Python 3.14 download attempt failed certificate
verification; the pinned Python 3.11 runtime completed verified downloads successfully.

## Known limits and next step

Schema shape/reference checks do not establish runtime readiness. Current serving forces
`local[2]`/loopback and hardcodes its source topic; model-state bootstrap/checkpoint mounts
are absent from the Spark chart; image references are unpublished examples. No operator,
webhook/CEL/defaulting, PVC provisioning, IAM/IRSA, Postgres/S3, image pull, cluster execution
or KEDA/HPA autoscaling was exercised. `docs/EKS_DEPLOYMENT.md` records required follow-up.
No blocking open question for Phase D. Do not port/deploy the cluster application as part
of Phase E unless separately requested; Phase E owns documentation/CI/CV work.

1. Review `results/manifests_report.md` and `docs/PHASE_D.md`.
2. When ready, say **"continue to Phase E"**. Do not advance automatically.

## Retained Phase C evidence and findings

## Evidence and reproduction

- Current runbook and full fix/script inventory: `docs/PHASE_C.md`.
- Measured report: `results/streaming_report.md`; full machine-readable evidence: `results/streaming_metrics.json`.
- Validation/JUnit: `results/phase_c_validation.json`, `results/phase_c_tests.xml`.
- Environment/model identity/shutdown: `results/docker_environment.json`, `results/serving_manifest.json`, `results/phase_c_shutdown.json`.
- Screenshots: `docs/images/phase_c_dashboard.png`, `docs/images/phase_c_mlflow.png` (actual local services).
- Plots: `results/charts/streaming_latency.png`, `results/charts/streaming_load_lag.png`.
- Large actual payload/acknowledgement/result/lag/progress/resource files remain locally under ignored `results/streaming/`.
- Primary evidence/report/screenshots were logged to local MLflow; model/measurement volumes were retained.
- `make up` prepares frozen artifacts and starts this project; `make stream-demo` runs the automated smoke;
  `make down` stops only this project and verifies it is stopped. The runbook gives the primary/load commands.
- Phase B metrics/validation evidence remain unchanged. Its original fit lock is preserved as `results/phase_b_environment.lock`.

## Integration decisions and fixes

Used digest-pinned Python 3.11.15/Java 17.0.17+10 and Kafka 3.7.2 arm64 bases, a hash-locked
runtime export and checksum-pinned Kafka connector jars. The canonical build path is
`docker/Dockerfile.runtime`; older standalone Dockerfiles are historical, not the tested stack.
Docker uses explicit limits: Spark 2 GiB/2 CPUs (local[2], 1g driver/executor config),
Kafka 1 GiB/1.5 CPUs (512 MiB heap), MLflow 768 MiB/1 CPU, dashboard 256 MiB/0.5 CPU,
runner 1.5 GiB/2 CPUs; the short-lived bootstrap is capped at 512 MiB.

Frozen selected RF, actual LR/RF/GBT voting and Isolation Forest artifacts were imported
into an HTTP-proxied local SQLite MLflow store. Fixed SQLAlchemy compatibility with a
2.0.36 pin; no fitted model or validation threshold was changed. The selected native
component identity/threshold is checked against the frozen ensemble/model manifest.

The shared feature function gained optional run grouping/timestamp metadata while
preserving default offline features and the seven model columns. Serving emits finalized
append windows after a 5-second event-time watermark with a 10-second trigger.
Runs are isolated by ID. A separate real-time heartbeat service drains tail windows
without future timestamps or contaminating scored traffic. Deterministic window keys
and a bounded dashboard store prevent duplicate updates inflating window counts.

Fixed acknowledgement callback argument order with an explicit per-event closure and
a regression test. The collector requires broker LogAppendTime, not producer-created
result timestamps. Exact source offsets confirm consumed inputs. Replaced obsolete
model lookup/threshold 0.5, unsafe joins, cache leaks and dashboard import-time connections.
A resource observer race at a one-off container exit was fixed; prior samples already
covered the primary and all three load stages. Initial failed probe evidence remains listed.

## Measured primary result

Seed 2026; 30,000 events over target 600s at 50 events/s. Actual offered rate 49.999979; steady offset-based processing 50.009072 events/s.
Acknowledged/confirmed consumed 30,000/30,000. Finalized windows 315/315; missing 0, truth/count mismatches 0, duplicate result messages 0.

| Detector | Online precision | Online recall | Online F1 | Offline test F1 |
|---|---:|---:|---:|---:|
| random_forest | 1.000000 | 0.661972 | 0.796610 | 0.908177 |
| ensemble | 1.000000 | 0.661972 | 0.796610 | 0.900596 |
| isolation_forest | 0.917763 | 0.982394 | 0.948980 | 0.816195 |
| rule_or | 1.000000 | 0.647887 | 0.786325 | 0.771823 |
| always-positive sanity reference | 0.901587 | 1.000000 | 0.948247 | — |

**Important limitation:** 90.158730% of online windows were positive. Always-positive F1 0.948247 nearly matches Isolation Forest. The high live baseline score is not evidence of robust anomaly detection. Models were frozen, not retuned to this prevalence.
The live rate/seed differ from offline data; burst lengths are measured in events, so their
duration relative to the fixed windows changes. This is a distribution comparison, not an
isolated causal experiment on event rate. Earlier Phase B held-out-type failures still apply.

Event → first finalized containing result at the broker: p50 25.627278s, p95 30.130775s, coverage 30,000/30,000. This includes window, watermark, trigger, Kafka and processing waits; not model-only latency.

| Detector | Detected / observed bursts | Median detection seconds | p95 detection seconds |
|---|---:|---:|---:|
| random_forest | 45 / 49 | 25.496444 | 34.154234 |
| ensemble | 45 / 49 | 25.496444 | 34.154234 |
| isolation_forest | 49 / 49 | 24.732056 | 30.057682 |
| rule_or | 45 / 49 | 25.496444 | 34.154234 |

Delay quantiles condition on detection; misses are explicit in the JSON. Multiple bursts
may share a window, so overlap credit is not causal attribution. Exact-input batch replay
matched all seven feature values and every detector flag; all maximum feature differences were zero.

## Measured short load stages

| Target events/s | Seconds | Source processing events/s | Lag envelope growth events/s | Stable |
|---:|---:|---:|---:|---|
| 1000 | 90 | 1000.615585 | 1.662857 | True |
| 2000 | 90 | 2000.898164 | 4.020000 | True |
| 3000 | 90 | 2015.684525 | 1003.722857 | False |

Highest tested stable target: **2000 events/s**. The 3,000/s stage queued faster than the stated 20,000-offset/10-second admission cap and
then drained completely. Stability means offered rate >=95% of target and envelope slope
<=5% of target after warm-up. These short local results are not an exact maximum or production capacity.
Maximum sampled total container memory: 2.665734 GiB over 117 samples; not instantaneous peak or whole-host RAM.

## Phase C verification and shutdown (historical)

Final unit/integration suite: 34 passed, no failures/errors/skips, 21.512s. Ruff lint/format, dependency checks and `git diff --check` passed. Third-party deprecation warnings remain; they were not suppressed as test passes.
Independent verification checked all 30,000 primary events, 315 windows, 30 evidence-file hashes, seeded payload reproduction, acknowledgement identities, scikit-learn metrics, broker-derived
latencies, frozen model hashes, replay predictions, source provenance and both actual PNG captures.
Successful end-to-end smoke checks: 2; the last used the documented `make stream-demo` target after load tests.
Primary MLflow run `33802ee0d4f24c739e91fd9d6354cdf7`; model bootstrap `baf196e0e1fa4a2abbd522130bb83b20`.
Final reports were attached to that local run. The final JUnit rerun after shutdown is tracked locally.
Scoped `make down` verified no running project containers and retained persistent volumes.
Unrelated pre-existing stopped cafe containers were untouched. No sampler/uploader/benchmark process remains active.
