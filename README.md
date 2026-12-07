# Large-Scale Log Anomaly Detector

> Current checkpoint: offline and local Docker streaming measurements are complete.
> See the [offline results](results/offline_report.md), [streaming results](results/streaming_report.md),
> [local streaming runbook](docs/PHASE_C.md), and [progress checkpoint](PROGRESS.md).
> EKS/KEDA: manifests and a deployment runbook for EKS, validated locally; not deployed to AWS.
> See the [manifest validation evidence](results/manifests_validation.json) and
> [Phase D scope and runtime limitations](docs/PHASE_D.md).
> The legacy quick start and deployment descriptions below are superseded by the current runbooks.

Real-time log anomaly detection pipeline: Kafka → Spark Structured Streaming →
Spark MLlib ensemble model (tracked in MLflow) → Flask dashboard, deployable locally
via Docker Compose. EKS/KEDA deployment artifacts are reference manifests; see the
[validation-only runbook](docs/PHASE_D.md).

See [`docs/IMPLEMENTATION_PLAN.md`](docs/IMPLEMENTATION_PLAN.md) for the full phase
breakdown and scope decisions, and [`docs/EKS_DEPLOYMENT.md`](docs/EKS_DEPLOYMENT.md)
for the reference EKS deployment checklist and unresolved runtime prerequisites.

## Architecture

```
                    ┌─────────────────────────────────────────────┐
                    │              Local dev (free)                │
                    └─────────────────────────────────────────────┘

 [log_producer.py] --> [Kafka: raw-logs] --> [Spark Structured Streaming] --> [Kafka: anomaly-results] --> [Flask dashboard]
   (synthetic logs)                                    |
                                                  loads model from
                                                         |
                                                         v
                                              [MLflow Model Registry]
                                                         ^
                                                         |
                                          [train_ensemble.py: LR + RF + GBT, soft-voted]
                                                  (Spark MLlib, offline batch)


                    ┌─────────────────────────────────────────────┐
                    │         Reference EKS (not deployed)        │
                    └─────────────────────────────────────────────┘

 [Kafka: raw-logs] --> [lag-consumer Deployment] --> [Kafka: raw-logs-validated] --> [SparkApplication (Spark Operator)] --> [Kafka: anomaly-results] --> [Flask Deployment]
        ^                       ^
        |                  scaled by
        |                KEDA ScaledObject
        |                (consumer lag)
        |
   producer / MSK
```

## No real patient/customer data

All log data is synthetically generated (`ingestion/log_producer.py`), with injected
anomaly bursts (error-rate spikes, latency spikes, rare log templates) used as ground
truth for both training labels and evaluation. No real production log data is used
anywhere in this project.

## Quick start (local, free)

```bash
cd docker
docker compose up -d kafka kafka-init mlflow

# In a separate terminal: start the synthetic log producer
pip install -r ../requirements.txt
python ../ingestion/log_producer.py --rate 20

# Build the offline training dataset (reuses the same generation logic as the producer)
python ../feature_engineering/build_training_data.py --n-events 200000

# Train the ensemble (registers the best model to MLflow as "production")
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
  ../training/train_ensemble.py --input ../feature_engineering/data/raw_logs/synthetic_logs.jsonl

# Bring up the streaming inference job + dashboard
docker compose up -d --build spark-streaming-infer dashboard
```

Open `http://localhost:8080` for the live dashboard.

## Project structure

```
ingestion/              Synthetic log producer + lightweight lag-consumer (Phase 1, 8)
feature_engineering/    Shared feature/label logic used by BOTH batch training and
                         streaming inference (Phase 2) -- one implementation, no drift
training/               Spark MLlib ensemble training + MLflow tracking (Phase 4)
streaming_inference/    Spark Structured Streaming verify + inference jobs (Phase 3, 5)
dashboard/               Flask live dashboard (Phase 6)
docker/                  Dockerfiles + docker-compose for full local stack (Phase 7)
helm/                   Helm charts: mlflow, flask-dashboard, spark-streaming (Phase 8)
k8s/                     Plain manifests: namespace, KEDA ScaledObject, lag-consumer,
                         eksctl cluster spec (Phase 8)
docs/                    Implementation plan + EKS deployment runbook (Phase 9)
```

## Key technical decisions

- **Shared feature module** (`feature_engineering/features.py`) is used by both the
  batch training path and the streaming inference path, so the model is never scored
  against features it wasn't trained on (a common real-world "training/serving skew" bug).
- **Soft-vote ensemble** (Logistic Regression + Random Forest + GBT) rather than a
  single model — Spark MLlib has no native multi-model ensemble Estimator that logs as
  one artifact, so the three components are tracked and loaded individually and voted
  on identically at both training-evaluation time and inference time.
- **MLflow Model Registry with a "production" alias**, not a hardcoded run ID — the
  streaming job always loads whatever is currently promoted, so re-training and
  re-promoting a better model doesn't require touching the streaming job's code.
- **KEDA for lag-based autoscaling**, attached to a lightweight stateless lag-consumer
  tier rather than directly to Spark's executor pool — Spark's own driver/executor
  model is not a plain `Deployment` KEDA can scale by replica count. The Spark chart
  configures a fixed executor pool; dynamic allocation is not enabled. KEDA scaling
  has not been exercised. See [the EKS runbook](docs/EKS_DEPLOYMENT.md).
- **Spark Operator (`SparkApplication` CRD)** rather than hand-rolled Spark-on-K8s pod
  specs — the standard, documented way to run Spark natively on Kubernetes.

## Results

Run `training/train_ensemble.py` and check the MLflow UI (`http://localhost:5000`) for
the actual measured precision/recall/F1/AUC of each base model and the ensemble on your
held-out test set — these numbers depend on dataset size, anomaly injection rate, and
training configuration, so they're tracked per-run in MLflow rather than fixed here.
