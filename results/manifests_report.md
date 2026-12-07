# Manifest validation result

Generated from `results/manifests_validation.json` (2026-12-07T13:36:48.532236+00:00).

Passed 7 Helm lint/template profiles and strict local schemas for 28 Kubernetes documents across those profiles and the plain manifests. Repeated profile resources are counted separately. The eksctl ClusterConfig passed its separate configuration schema.

| Helm profile | Valid | Invalid | Errors | Skipped |
|---|---:|---:|---:|---:|
| dashboard-default | 3 | 0 | 0 | 0 |
| dashboard-ingress-fixed | 3 | 0 | 0 | 0 |
| mlflow-sqlite-local | 4 | 0 | 0 | 0 |
| mlflow-postgres-local | 4 | 0 | 0 | 0 |
| mlflow-sqlite-s3 | 4 | 0 | 0 | 0 |
| mlflow-postgres-s3-existing-sa | 3 | 0 | 0 | 0 |
| spark-default | 4 | 0 | 0 | 0 |

| Plain manifest | Valid | Invalid | Errors | Skipped |
|---|---:|---:|---:|---:|
| k8s/namespace.yaml | 1 | 0 | 0 | 0 |
| k8s/lag-consumer-deployment.yaml | 1 | 0 | 0 | 0 |
| k8s/keda-scaledobject.yaml | 1 | 0 | 0 | 0 |

Saved JUnit snapshot: 46 tests, 0 failures, 0 errors, 0 skipped; 23.099 seconds. The JSON records its file hash.

This establishes local schema shape and selected resource references. No cluster was contacted or deployed; no image startup or scaling was tested.

Not exercised:

- kind or any Kubernetes cluster
- AWS/EKS APIs or resources
- image pull/startup or distributed Spark execution
- operators/webhooks/CEL/defaulting/reconciliation
- KEDA/HPA scaling under load
- Kafka delivery, model bootstrap, PVC provisioning, IAM/IRSA, S3 or Postgres

See [manifest validation](../docs/manifest-validation.md) and the [reference EKS runbook](../docs/EKS_DEPLOYMENT.md) for runtime gaps and reproduction.
