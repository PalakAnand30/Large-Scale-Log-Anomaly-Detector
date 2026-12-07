# Evidence-based CV bullets

Generated from saved offline/streaming evidence; synthetic data, local laptop only.

- Built a reproducible Kafka–Spark–MLflow–Flask anomaly-detection experiment on 200,000 synthetic events; used purged chronological evaluation and block bootstrap, measuring ensemble F1 0.900596 against validation-selected baseline isolation_forest F1 0.816195; documented unseen latency/rare-template recall failures (0.002439/0.003650).
- Instrumented 30,000 live synthetic events and 315 finalized windows, verified exact-input batch/stream feature and prediction parity, and measured broker-result latency p50/p95 25.627/30.131s, including window/watermark waits.
- Measured a highest tested stable target of 2000 events/s for 90s on a local Apple M5 laptop; reported growing lag at 3000 events/s and kept EKS/KEDA claims limited to locally validated manifests, with no AWS deployment.
