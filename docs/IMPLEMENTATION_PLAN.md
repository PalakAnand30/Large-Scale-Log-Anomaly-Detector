# Implementation record and remaining work

This document replaces the original aspirational phase plan. The original build specification is
[archived](archive/LOG_ANOMALY_SPEC.md); current runbooks and evidence are linked below. There is
no precision target presented as an achieved result, no production alias, and no cloud
or autoscaling outcome implied by a manifest.

| Phase | Delivered | Evidence |
|---|---|---|
| A | Seeded synthetic events, shared features, explicit labels, pinned environment, local Spark tests | [Dataset evidence](../results/dataset_metrics.json), [runbook](dataset-generation.md) |
| B | Purged chronological splits, validation tuning, static/rolling/unsupervised baselines, native Spark models and actual soft voting, type holdouts, block bootstrap, legacy split diagnostic | [Offline metrics](../results/offline_metrics.json), [report](../results/offline_report.md), [runbook](offline-evaluation.md) |
| C | Bounded arm64 local Docker Kafka/MLflow/Spark/Flask stack, frozen model import, acknowledged input, independent truth, broker latency, exact-input replay, short load stages and screenshots | [Streaming metrics](../results/streaming_metrics.json), [report](../results/streaming_report.md), [runbook](local-streaming.md) |
| D | Helm lint/rendering, strict offline built-in/custom schemas and selected cross-resource checks; no deployment | [Manifest evidence](../results/manifests_validation.json), [report](../results/manifests_report.md), [runbook](manifest-validation.md) |
| E | Generated README/CV with source hashes, CI definition and isolated tiny offline smoke, updated implementation record | [Publication provenance](../results/publication_provenance.json), [workflow](../.github/workflows/ci.yml), [runbook](publication-and-ci.md) |

## Evaluation and serving decisions

Labels come from the generator's injected bursts, not real incidents. The primary
window label means any anomalous event; the stricter majority-label task is fitted and
tuned separately. Event and burst metadata are excluded from model inputs.

Chronological splitting and a purge gap precede every fit. Thresholds and the strongest
baseline are chosen on validation; held-out types are absent from training and validation.
The random-split comparison reports signed differences and overlap rather than assuming
uniform inflation. Read the saved CIs and weak unseen-type recall with the headline scores.

The selected random forest beat the validation-selected baseline and is served through
`log-anomaly-selected@validated`. The actual LR/RF/GBT voting artifact is imported into
local streaming as `log-anomaly-ensemble@evaluated`. These names describe evaluation,
not production promotion. The CI smoke uses isolated data/artifacts, reduced model sizes
and independent metric/loaded-artifact checks; its scores do not feed the README or CV.

The measured stream goes directly from `raw-logs` to local Spark. The optional lag-validation
tier exists only in reference manifests. KEDA targets that Deployment; it does not scale
Spark executors, and dynamic allocation is not enabled in the Spark chart.

## Scope that remains unproved

- Real-log detection, multi-seed external validity and reliable detection of new anomaly types.
- Exactly-once delivery, durable dashboard state, fault recovery, production security or availability.
- Long-duration capacity beyond the saved laptop stages or a hardware maximum independent of admission limits.
- Cluster-ready Spark execution, model/bootstrap/checkpoint volumes, image publishing, Kafka delivery behavior of the reference lag tier, storage/controller integration, IAM/IRSA, Postgres/S3 and actual autoscaling.
- CI runs on every push and pull request. The recorded published commit passed its hosted checks; local unpushed changes are checked separately.

EKS/KEDA remain **manifests and a deployment runbook for EKS, validated locally; not
deployed to AWS**. The [reference checklist](EKS_DEPLOYMENT.md) lists deployment gaps.
No AWS resources may be created under the current instructions. Any future runtime work
must be explicitly scoped and its observations saved before claims are changed.

All phases end with a local commit and a stop. Publishing/pushing requires the user's
explicit instruction. [PROGRESS.md](../PROGRESS.md) records the current checkpoint.
