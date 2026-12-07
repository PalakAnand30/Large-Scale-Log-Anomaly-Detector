# Phase D — local manifest validation only

Phase D provides a repeatable static validation path and fixes manifest defects found
while reviewing it. The generated [validation report](../results/manifests_validation.json)
is the source for actual outcomes; the [generated summary](../results/manifests_report.md)
contains the passed profile/document counts and saved test results. This document
makes no cluster runtime claim.

The user approved the project-local installation on 2026-12-07; both binaries were
installed and all profile/schema/regression checks passed. No kind cluster was created.

## Reproduce

The specification requires asking before installing Helm, kubeconform or kind. The
explicit installer is separate from `make setup` and validation; run it only after
permission. It downloads Helm 3.16.4 and kubeconform 0.6.7 into ignored `.tools/bin`,
checks pinned official archive SHA-256 values, and installs no system packages.
Darwin arm64 and Linux arm64/amd64 archives are pinned in `validation/tool_versions.json`.

```bash
bash scripts/local_env.sh python -m scripts.setup_manifest_tools  # only after approval
make validate-manifests
make lint
make test
```

Validation uses local schemas only, with no fallback download or ignore-missing-schema
option. Every schema fixture hash is verified. No kubectl command or cluster connection
is made. It checks an archived Kubernetes 1.30.0 compatibility target, Spark Operator
2.0.0 and KEDA 2.16.0 CRDs, and separately the eksctl 0.194.0 ClusterConfig schema.
These pins are validation fixtures, not current EKS support recommendations.
[Schema provenance and limitations](../validation/README.md) include the upstream URLs,
source hashes and transformations. Rendered YAML is saved under `results/manifests/`.

## Coverage and changes

- Strict Helm lint and rendering for every chart; dashboard default/HPA and optional
  Ingress/fixed replica branches; all SQLite/Postgres × local/S3 MLflow storage pairs,
  including an existing ServiceAccount and optional Ingress; default SparkApplication.
- Strict local schemas for every rendered resource, Namespace, lag-consumer Deployment
  and KEDA ScaledObject. ClusterConfig is validated separately as eksctl configuration.
- Checks for Service selectors, Ingress/HPA targets, PVC references, Spark RBAC and
  KEDA namespace/target/topic/group/broker consistency.
- MLflow local artifacts now get persistent storage even with Postgres. Shared local
  storage uses a single replica/Recreate strategy. Invalid store types, absent S3
  bucket/existing ServiceAccount names and unsafe local replication fail rendering.
- MLflow explicitly proxies artifacts, sets the S3 region and runs one worker.
  Dashboard and lag-consumer explicitly select their startup command. Ingress uses
  `ingressClassName`; workload images are unpublished versioned examples, with arm64
  scheduling and explicit resource bounds. Spark adds CPU limits/memory overhead.
- Corrected MLflow service DNS/release namespace, RBAC subject namespaces, and stale
  claims that KEDA/dynamic allocation scales Spark. Added regression tests for storage,
  invalid configuration, KEDA mismatch and misspelled custom-resource fields.

## Deliberately not exercised

No kind cluster, operator, admission webhook, cloud API or AWS resource is used. No image
is pulled, workload started or autoscaling measured. Container services remain stopped.
The [EKS runbook](EKS_DEPLOYMENT.md) lists unresolved deployment prerequisites: current
Spark code forces local execution, input-topic configuration is hardcoded, model-state
bootstrap/checkpoint mounts are absent, placeholder images are unpublished, and Kafka,
IAM/IRSA, Postgres/S3, storage/controller integration and delivery semantics are untested.
A passing schema establishes shape and selected references, not deployment readiness.

Phase E still owns the full README rewrite, CI and CV bullets. Stop after Phase D's
local commit; do not push or start Phase E without the user's instruction.
