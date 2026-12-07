# Reference EKS deployment runbook — not executed

This repository contains manifests and a deployment runbook for EKS. Phase D checks
rendering and schemas locally; it does not contact Kubernetes or AWS. See
[Phase D](PHASE_D.md) and the generated [validation evidence](../results/manifests_validation.json)
for the exact scope and versions. No EKS/KEDA deployment or autoscaling result is claimed.

The measured implementation is the [local Docker stack](PHASE_C.md). The manifests
below require further integration work before a cluster deployment. This runbook is a
future deployment checklist, not a tested sequence of commands. Do not run `eksctl`,
`kubectl apply`, `helm install`, registry pushes or AWS commands during this workflow.

## Local validation

After the separately approved project-local validator setup:

```bash
make validate-manifests
make lint
make test
```

The validator has no cluster dependency, uses `KUBECONFIG=/dev/null`, and only invokes
`helm version/lint/template` and kubeconform against saved local schemas. It installs
nothing and does not consult the current Kubernetes context. No kind cluster is needed.

## Intended component connections

| Component | Reference configuration | Dependencies still needed |
|---|---|---|
| Namespace | `k8s/namespace.yaml`, `log-anomaly` | Kubernetes API server |
| MLflow | `helm/mlflow`, release `mlflow-server` | PVC for SQLite **or** local artifacts; existing Secret for Postgres; IRSA for S3 |
| Lag validation tier | `k8s/lag-consumer-deployment.yaml` | Kafka `raw-logs` → `raw-logs-validated`, group `log-anomaly-consumers` |
| KEDA | `k8s/keda-scaledobject.yaml` | KEDA operator; targets only `log-anomaly-lag-consumer`, matching topic/group/broker |
| Spark | `helm/spark-streaming` | Spark Operator; cluster-ready application and model/bootstrap/checkpoint storage |
| Dashboard | `helm/flask-dashboard` | Kafka `anomaly-results`; optional Ingress controller; CPU HPA metrics server |

The Spark executor count is fixed in the chart. Dynamic allocation is not enabled.
KEDA does not scale Spark executors. A valid ScaledObject schema does not demonstrate
that its scaler or the consumer works under load. The lag consumer's exec readiness
probe checks only that Python starts, and its auto-commit/send behavior has no measured
delivery guarantee here. It is outside the measured Phase C path.

## Preflight work before any future deployment

1. Obtain separate explicit authorization for cloud use and costs. Reassess supported
   EKS/Kubernetes versions, regions, network/subnet policies, IAM, capacity and teardown.
   `eksctl-cluster.yaml` is an archived Kubernetes 1.30/eksctl 0.194.0 schema fixture,
   **not** a current EKS version recommendation. No cost estimate was measured here.
2. Select and pin compatible operator/controller charts. The local schema fixtures use
   Spark Operator 2.0.0 and KEDA 2.16.0, not an assertion that these are current releases
   or a supported production combination. Install required CRDs/controllers only after
   compatibility and security review. ALB Ingress and HPA also need their controllers.
3. Provision Kafka and its topics, partitions, retention, ACLs and authentication.
   The example broker DNS assumes an external Kafka installation, not supplied manifests.
   Decide whether the optional lag-validation tier is needed and test its offset/delivery
   behavior. Match the Spark subscription to its output topic.
4. Build arm64 or multi-architecture images from the pinned `docker/Dockerfile.runtime`,
   publish only when explicitly authorized, and replace every `example.invalid` image
   with an immutable registry digest. These placeholders are intentionally unpublished.
   Workloads select arm64 nodes; the reference node type is arm64. The older standalone
   Dockerfiles are not the measured build path. No image pull was tested in Phase D.
5. Port Spark serving before using the SparkApplication: the current entry point calls
   `local_spark_session`, forces `local[2]` and loopback binding, and does not use the
   `RAW_LOGS_TOPIC` environment variable supplied by the chart (it subscribes to `raw-logs`).
   It therefore cannot be treated as verified distributed Spark execution. Remove those
   local assumptions, supply pod networking, and test the actual cluster submission path.
6. Supply frozen model registry artifacts and `model_state.json`, an explicit bootstrap
   procedure, writable evidence storage and durable checkpoint/model-state volumes.
   The local Compose bind mounts/bootstrap are not reproduced by the Spark chart.
   Test restart/recovery and Kafka topic timestamp settings before measuring anything.
7. For MLflow, choose SQLite/local storage for a single replica or Postgres/S3 for remote
   stores. SQLite **or** local artifacts creates a PVC and requires one replica. Provide
   the Postgres Secret separately; its driver and connectivity are untested. With S3,
   configure a scoped ServiceAccount/IRSA policy and bucket access. Artifact serving uses
   MLflow's proxy; no client-local PVC paths are advertised as artifact locations.
   When `serviceAccount.create=false`, supply an existing account name explicitly.
8. Deploy namespace/dependencies, MLflow and bootstrap, optional lag tier/KEDA, ported
   Spark, then dashboard. Enable Ingress deliberately and supply DNS/TLS/authentication;
   example ingress hosts are placeholders. Check rollout, scheduling, PVC attachment,
   probes and controller events before producing traffic. No claim of production
   security or availability is made by these schemas.
9. Measure end-to-end results, recovery and scaling on that environment. Record actual
   inputs, resource settings and observations separately from the saved laptop results.
10. Plan teardown before provisioning: stop workloads/Ingress, remove controllers and
    cluster, then verify load balancers, volumes, buckets, registries and other retained
    resources explicitly. This repository has not executed or verified cloud teardown.

## What the local checks establish

Strict Helm lint/template checks cover defaults and selected storage/Ingress/HPA/
ServiceAccount branches. Pinned standalone JSON schemas cover built-in resources plus
SparkApplication and ScaledObject. Cross-resource checks catch Service selectors,
Ingress/HPA targets, PVC references, Spark RBAC and KEDA consumer configuration links.

The eksctl file is checked separately against its configuration schema; it is not a
Kubernetes API resource. Schema validation does not execute admission webhooks, CEL,
operator reconciliation, IAM, networking, image startup, storage provisioning or scaling.
No cluster (including kind), AWS service or paid resource was used for these checks.
