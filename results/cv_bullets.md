# CV bullets

Generated from saved results. Synthetic logs and local laptop measurements; no AWS deployment.

- Built a Kafka, Spark, MLflow and Flask log anomaly detector using 200,000 synthetic events. Random Forest achieved F1 0.908 on a chronological test set, compared with 0.816 for Isolation Forest and 0.772 for a combined threshold rule; documented near-zero recall on unfamiliar latency and rare-template anomalies.
- Verified exact batch and streaming feature and prediction agreement on 30,000 live synthetic events and 315 windows. Measured end-to-end latency of 25.8s at the median and 30.3s at the 95th percentile, including window and watermark waits.
- Tested a stable target of 2000 events/s for 90s on a local Apple M5 laptop, with growing lag at 3000 events/s. Validated Kubernetes manifests locally without claiming a cloud deployment or production capacity.
