# Phase-Wise Implementation Plan
## Large-Scale Log Anomaly Detector
**Apache Spark · Kafka · Spark MLlib · MLflow · Kubernetes (EKS) · Flask**

---

## Scope decisions (read before the phases)

1. **Ground truth for "anomaly."** Real-world log anomaly detection needs labeled
   examples to train and to honestly report precision against. This plan generates a
   synthetic but realistic log stream (web-service-style logs: request lines, error
   codes, latencies, stack traces) with injected anomaly patterns (error-rate spikes,
   latency spikes, rare/unseen log templates, malformed sequences). No real production
   log data or customer data is used.
2. **"Ensemble model, 94% precision"** is a target outcome to measure toward, not an
   input to hardcode. The pipeline builds a genuine ensemble (Logistic Regression +
   Random Forest + Gradient-Boosted Trees via Spark MLlib, combined by soft-vote) and
   reports whatever precision it actually achieves on held-out data.
3. **EKS costs real money once applied.** Every Kubernetes/Helm/EKS phase produces real,
   complete manifests meant to run on your own AWS account — but provisioning the
   cluster is a deliberate, explicit step you take, not something done automatically.
   Local development (Phases 1–6) runs entirely on Docker Compose, free of AWS cost.
4. **Consumer-lag autoscaling = KEDA.** Kubernetes' built-in HPA only scales on CPU/memory.
   Real lag-based autoscaling on Kafka consumer groups is implemented via KEDA's Kafka
   scaler, which is the standard, documented pattern AWS itself recommends for this
   exact use case (EKS + MSK/Kafka + consumer-lag-driven scaling).

---

## Phase 1 — Local environment & Kafka setup
**Goal:** A working local Kafka cluster and a synthetic log producer, no cloud cost.

- Docker Compose stack: Zookeeper + Kafka broker (or KRaft-mode Kafka, no Zookeeper).
- Topic creation script (`raw-logs` topic, multiple partitions to exercise parallelism).
- A Python log producer that simulates a realistic web-service log stream: normal
  traffic plus injected anomaly bursts (error-rate spikes, latency spikes, rare
  templates) at configurable rates, so the dataset has real, known ground truth.
- Sanity check: consume a few messages with a plain Kafka console consumer.

## Phase 2 — Feature engineering & labeling
**Goal:** Turn raw unstructured log lines into structured, model-ready features with
ground-truth labels.

- Log line parser: regex/template-based extraction of timestamp, log level, status
  code, latency, service name, message template (lightweight Drain-style templating).
- Feature set per time window: error rate, average/percentile latency, request volume,
  count of distinct templates, count of rare/unseen templates, count of 5xx vs 4xx.
- Label generation tied to the producer's injected-anomaly ground truth (since this is
  synthetic data, the producer's intent is the source of truth for "is this window
  anomalous").
- Output: a labeled, windowed feature table saved as Parquet — the batch training set.

## Phase 3 — Spark Structured Streaming ingestion pipeline
**Goal:** Real consume-from-Kafka, parse, and window logic, running locally against the
Phase 1 Kafka cluster.

- Spark Structured Streaming job reading from the `raw-logs` Kafka topic.
- Schema-on-read parsing of the raw JSON/text log payload.
- Tumbling/sliding window aggregation producing the same feature columns as Phase 2's
  batch path (kept in one shared module so batch-training features and streaming-
  inference features can never silently drift apart).
- Output to console/Parquet sink for local verification before model integration.

## Phase 4 — Model training with Spark MLlib + MLflow
**Goal:** Train the ensemble offline on the Phase 2 batch dataset; track and register it.

- Train/val/test split of the labeled feature table.
- Three Spark MLlib base learners: Logistic Regression, Random Forest, GBTClassifier.
- Ensemble combination: soft-vote (average predicted probability) across the three.
- MLflow: every run (each base model + the ensemble) logged with params, metrics
  (precision, recall, F1, AUC), and the model artifact itself.
- Best ensemble registered in the MLflow Model Registry, promoted to a "Production"
  alias/stage, so downstream consumers (Phase 5) always load by name+stage, not by
  hardcoded run ID.

## Phase 5 — Real-time inference integration
**Goal:** Wire the registered model into the live streaming pipeline.

- Streaming job (extends Phase 3) loads the Production-staged model from the MLflow
  Model Registry at startup.
- Each micro-batch's windowed features are scored by the model inside
  `foreachBatch`.
- Predictions (window, features, anomaly flag, anomaly probability) written to an
  `anomaly-results` Kafka topic (and/or Parquet) for the dashboard to consume.

## Phase 6 — Flask dashboard
**Goal:** A live view of pipeline health and detected anomalies.

- Flask app with a background consumer thread reading `anomaly-results`.
- In-memory rolling buffer of recent windows/anomalies (simple, dependency-free; a real
  production version would back this with a database, called out explicitly as a next
  step rather than over-built here).
- Endpoints: a dashboard page (charts: anomaly rate over time, recent flagged windows,
  current consumer lag) and a `/api/anomalies` JSON endpoint.
- `/health` and `/ready` endpoints for Kubernetes liveness/readiness probes later.

## Phase 7 — Containerization
**Goal:** Buildable, runnable images for every component.

- Dockerfile for the Spark job image (base Spark image + job code + Kafka/MLflow
  connector jars).
- Dockerfile for the Flask dashboard.
- MLflow server uses the official/community MLflow image with a Helm-configured
  backend store and artifact root (no custom image needed).
- `docker-compose.yml` tying Kafka + producer + MLflow + Spark + Flask together for a
  full local end-to-end run before ever touching Kubernetes.

## Phase 8 — Kubernetes / EKS deployment
**Goal:** Production-shaped deployment manifests for AWS EKS — written to be applied by
you, on your own account, when ready to incur AWS cost.

- `eksctl`/Terraform-style cluster spec (managed node group, IAM roles for service
  accounts) — included as reference, not auto-executed.
- Helm chart: MLflow server (Deployment + Service, backed by S3 artifact store + an RDS
  or SQLite-on-PVC backend store, environment-configurable).
- Helm chart: Spark Structured Streaming job, deployed via the Spark Operator
  (`SparkApplication` CRD) — the standard, documented way to run Spark natively on
  Kubernetes rather than hand-rolling Spark-on-K8s pod specs.
- Helm chart: Flask dashboard (Deployment + Service + Ingress).
- KEDA installed via its own Helm chart; a `ScaledObject` manifest scaling the streaming
  consumer deployment on Kafka consumer-group lag (the project's literal autoscaling
  requirement).
- One `values.yaml` per chart with sane defaults, so changing replica counts, resource
  limits, or the Kafka bootstrap address doesn't require editing templates.

## Phase 9 — Pulling it together
**Goal:** Documentation an interviewer or new contributor could actually use.

- Top-level README: architecture diagram (ASCII/text), local quick-start, EKS deployment
  runbook, cost notes.
- A results/metrics summary populated from the actual Phase 4 MLflow run, not target
  numbers.

---

## What runs where

| Phases | Needs AWS? | Needs Kubernetes? | Cost |
|---|---|---|---|
| 1–7 | No | No | Free (local Docker) |
| 8 | Yes | Yes | Real EKS/node/MSK cost once applied |
| 9 | No | No | Free |
