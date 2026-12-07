# Offline schema fixtures

`schema_sources.json` records each upstream URL, original SHA-256, transformation
and the saved schema SHA-256. The validator verifies every saved hash before use.
Descriptions/titles/examples are removed to keep fixtures small. Built-in validation
keywords come from Kubernetes 1.30.0 standalone strict schemas at a fixed revision.
This is an archived compatibility target, not a current EKS support recommendation.

Spark Operator 2.0.0 and KEDA 2.16.0 schemas are extracted from their tagged CRDs.
Structured objects are closed to catch misspelled fields; explicit maps and
preserve-unknown fields stay open. Standard Kubernetes metadata replaces the CRD's
unconstrained metadata object. These fixtures do not implement admission webhooks,
CEL rules, defaulting or reconciliation. Kafka trigger metadata is a free string map
in KEDA's schema; the validator separately checks its topic/group/target connections.

`ClusterConfig` uses the eksctl 0.194.0 configuration schema separately; it is not a
Kubernetes API resource. Its cloud-side semantics and supported EKS versions are not
checked. No schema or tool download is needed during `make validate-manifests`.

Tool versions and official archive checksums are in `tool_versions.json`. Installing
them is a separate explicit step requiring permission under specification Phase D.2:

```bash
bash scripts/local_env.sh python -m scripts.setup_manifest_tools
make validate-manifests
```

Upstream projects: [Kubernetes schemas](https://github.com/yannh/kubernetes-json-schema),
[Spark Operator](https://github.com/kubeflow/spark-operator/tree/v2.0.0),
[KEDA](https://github.com/kedacore/keda/tree/v2.16.0),
[eksctl](https://github.com/eksctl-io/eksctl/tree/v0.194.0),
[Helm](https://github.com/helm/helm/releases/tag/v3.16.4),
[kubeconform](https://github.com/yannh/kubeconform/releases/tag/v0.6.7).
