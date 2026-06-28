# EKS Deployment Runbook

This is the exact sequence to deploy the Large-Scale Log Anomaly Detector to your own
AWS account. **Every step here costs money once applied** — read through fully before
running anything, and tear down (last section) when you're done demoing/testing.

---

## 0. Prerequisites

- AWS CLI configured with credentials that can create EKS clusters, IAM roles, ECR repos
- `eksctl`, `kubectl`, `helm` installed locally
- Docker installed locally (to build and push images to ECR)

## 1. Create the EKS cluster

```bash
eksctl create cluster -f k8s/eksctl-cluster.yaml
# Takes ~15-20 minutes. Verify:
kubectl get nodes
```

## 2. Create the namespace

```bash
kubectl apply -f k8s/namespace.yaml
kubectl config set-context --current --namespace=log-anomaly
```

## 3. Install cluster-level operators

```bash
# AWS Load Balancer Controller (for Ingress -> ALB)
helm repo add eks https://aws.github.io/eks-charts
helm install aws-load-balancer-controller eks/aws-load-balancer-controller \
  -n kube-system --set clusterName=log-anomaly-detector

# Spark Operator (runs SparkApplication CRDs -- used by helm/spark-streaming)
helm repo add spark-operator https://kubeflow.github.io/spark-operator
helm install spark-operator spark-operator/spark-operator \
  -n spark-operator --create-namespace --set webhook.enable=true

# KEDA (consumer-lag-based autoscaling -- used by k8s/keda-scaledobject.yaml)
helm repo add kedacore https://kedacore.github.io/charts
helm install keda kedacore/keda -n keda --create-namespace
```

## 4. Deploy Kafka

Two options, pick one:

**Option A — Strimzi operator (Kafka running inside the cluster):**
```bash
helm repo add strimzi https://strimzi.io/charts/
helm install kafka-operator strimzi/strimzi-kafka-operator -n kafka --create-namespace
# Then apply a Kafka CR (see Strimzi docs) to actually provision the broker.
```

**Option B — Amazon MSK (managed Kafka, recommended for a "real" deployment):**
Provision via the AWS console/Terraform/CDK (outside this repo's scope), then point
every `bootstrapServers` value in this project's Helm values.yaml files at your MSK
broker endpoints instead of `kafka-bootstrap.kafka.svc.cluster.local:9092`.

## 5. Build and push images to ECR

```bash
aws ecr get-login-password --region us-east-1 | docker login --username AWS \
  --password-stdin <ACCOUNT_ID>.dkr.ecr.us-east-1.amazonaws.com

for repo in log-anomaly-spark log-anomaly-mlflow log-anomaly-dashboard log-anomaly-lag-consumer; do
  aws ecr create-repository --repository-name $repo --region us-east-1 || true
done

docker build -f docker/Dockerfile.spark -t <ACCOUNT_ID>.dkr.ecr.us-east-1.amazonaws.com/log-anomaly-spark:latest .
docker build -f docker/Dockerfile.mlflow -t <ACCOUNT_ID>.dkr.ecr.us-east-1.amazonaws.com/log-anomaly-mlflow:latest docker/
docker build -f docker/Dockerfile.flask -t <ACCOUNT_ID>.dkr.ecr.us-east-1.amazonaws.com/log-anomaly-dashboard:latest .
docker build -f docker/Dockerfile.lag-consumer -t <ACCOUNT_ID>.dkr.ecr.us-east-1.amazonaws.com/log-anomaly-lag-consumer:latest .

for repo in log-anomaly-spark log-anomaly-mlflow log-anomaly-dashboard log-anomaly-lag-consumer; do
  docker push <ACCOUNT_ID>.dkr.ecr.us-east-1.amazonaws.com/$repo:latest
done
```

Update each chart's `values.yaml` `image.repository` field to your ECR registry URL.

## 6. Deploy MLflow

```bash
helm install mlflow-server helm/mlflow -n log-anomaly
kubectl wait --for=condition=available deployment/mlflow-server-mlflow -n log-anomaly --timeout=120s
```

For production, edit `helm/mlflow/values.yaml`: set `backendStore.type: postgres` (point
at an RDS instance, credentials in a K8s Secret) and `artifactStore.type: s3` (point at
an S3 bucket, with IRSA configured on the MLflow ServiceAccount for access).

## 7. Run training (one-off Job, not a long-running Deployment)

Training is a batch job, not something that runs continuously in the cluster. Easiest
path: run it from your local machine against the cluster's MLflow endpoint (port-forward
or via the Ingress), the same way you did locally in Phase 4 — just point
`MLFLOW_TRACKING_URI` at the cluster's MLflow URL instead of `localhost:5000`.

## 8. Deploy the lag-consumer + KEDA ScaledObject

```bash
kubectl apply -f k8s/lag-consumer-deployment.yaml
kubectl apply -f k8s/keda-scaledobject.yaml
kubectl get scaledobject -n log-anomaly   # verify KEDA picked it up
```

## 9. Deploy the Spark streaming inference job

```bash
helm install spark-streaming helm/spark-streaming -n log-anomaly
kubectl get sparkapplications -n log-anomaly
kubectl logs -n log-anomaly -l role=driver -f   # tail the driver's logs
```

## 10. Deploy the Flask dashboard

```bash
helm install dashboard helm/flask-dashboard -n log-anomaly
kubectl get ingress -n log-anomaly   # get the ALB hostname
```

## 11. Verify end-to-end

- Produce some synthetic log traffic into the cluster's Kafka (run `ingestion/log_producer.py`
  locally pointed at the MSK/Strimzi broker, or run it as another in-cluster Job).
- Watch the Spark driver logs for scored batches.
- Open the dashboard Ingress URL and confirm anomalies are appearing.
- `kubectl get hpa,scaledobject -n log-anomaly` to watch autoscaling react to load.

---

## Tearing everything down (do this when finished)

```bash
helm uninstall dashboard spark-streaming mlflow-server -n log-anomaly
kubectl delete -f k8s/keda-scaledobject.yaml -f k8s/lag-consumer-deployment.yaml
helm uninstall keda -n keda
helm uninstall spark-operator -n spark-operator
helm uninstall aws-load-balancer-controller -n kube-system
eksctl delete cluster -f k8s/eksctl-cluster.yaml
```

Double check in the AWS console that the EKS cluster, its node group's EC2 instances,
and any load balancers created by the Ingress controller are actually gone — orphaned
load balancers in particular are a common surprise line item if torn down out of order.
