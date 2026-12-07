# Measured local streaming results

Generated from saved producer, acknowledgement, broker-timestamped result, Spark progress and lag evidence.

Primary run: seed **2026**, **30,000 events** at a target **50 events/s** for **600 seconds**. Achieved offered rate: **49.998 events/s**.

Acknowledged/confirmed consumed: **30,000/30,000**. Unique finalized windows: **315/315**; missing: **0**; truth/count mismatches: **0**; duplicate result messages: **0**.

Measured steady input processing: **50.050 events/s** from completed source-offset progression over wall time, not rows divided by CPU processing duration.

| Detector | Online precision | Online recall | Online F1 | Offline test F1 |
|---|---:|---:|---:|---:|
| random_forest | 1.000000 | 0.611111 | 0.758621 | 0.908177 |
| ensemble | 1.000000 | 0.592593 | 0.744186 | 0.900596 |
| isolation_forest | 0.193431 | 0.981481 | 0.323171 | 0.816195 |
| rule_or | 1.000000 | 0.592593 | 0.744186 | 0.771823 |
| always positive (sanity reference) | 0.171429 | 1.000000 | 0.292683 | — |

An always-positive detector would have F1 **0.292683** on this capture. Compare that reference with every detector before interpreting a score as detection skill. This is a post-measurement sanity calculation, not a retuned detector or a selection change.

Online positive-window rate: **17.142857%**. The offline data used a different seed and a lower event rate. Burst duration is still measured in events, so at the higher live rate bursts are shorter and feature/window distributions change. These tables compare different synthetic distributions, not repeated samples of an identical task.
The primary burst-start probability is **0.000114083** per normal-state event. Its pre-run expectation and assumptions are saved in `results/stream_prevalence_plan.json`. The earlier high-prevalence capture is retained in `results/earlier_streaming_metrics.json` and in `earlier_primary_runs`; it is not the current primary.

## Latency and detection delay

Event timestamp → broker LogAppendTime of its first finalized containing window: **p50 25.778s; p95 30.279s**. Coverage: **30,000/30,000 events**.

This includes producer/Kafka time, window closure, a 5-second event-time watermark, the 10-second trigger schedule and model/sink processing. It is not per-request inference latency. The producer, Kafka broker, Spark and collector share the Docker VM clock. After production, a separate heartbeat service advances real event time to finalize tail windows; heartbeats are excluded from scores, accuracy and primary throughput counts.

| Detector | Detected / injected bursts | Median detection seconds (detected only) | p95 detection seconds (detected only) |
|---|---:|---:|---:|
| random_forest | 4 / 4 | 34.415 | 45.434 |
| ensemble | 3 / 4 | 30.404 | 37.623 |
| isolation_forest | 4 / 4 | 27.415 | 30.084 |
| rule_or | 3 / 4 | 30.404 | 37.623 |

## Batch replay of the exact live input

Passed: **True**. Batch windows: **315**. Missing/extra online windows: **0/0**.
Maximum feature differences: `{'request_count': 0, 'error_rate': 0.0, 'avg_latency_ms': 0.0, 'p95_latency_ms': 0, 'distinct_template_count': 0, 'rare_template_count': 0, 'rare_template_rate': 0.0}`.
Prediction flag differences: `{'random_forest': 0, 'ensemble': 0, 'isolation_forest': 0, 'rule_or': 0}`.

The models and validation-selected thresholds were frozen from the original offline evaluation. No online tuning or retraining was performed.

## Short local load tests

Each stage excludes its initial warm-up from the lag trend. Spark source lag is broker log-end offset minus the checkpointed source end offset, summed over partitions. Minimum lag per trigger bucket reduces normal microbatch sawtooth effects. Stable means achieved offered rate is at least 95% of target and the lag minimum-envelope slope is no more than 5% of target. This tolerance and criterion were set before the load stages.

| Target events/s | Seconds | Offered events/s | Steady source processing events/s | Lag envelope growth events/s | Stable |
|---:|---:|---:|---:|---:|---|
| 1000 | 90 | 1000.000 | 1000.616 | 1.663 | True |
| 2000 | 90 | 1999.990 | 2000.898 | 4.020 | True |
| 3000 | 90 | 2999.955 | 2015.685 | 1003.723 | False |

Highest tested stable rate: **2000 events/s**.
This is a short laptop result for the stated setup, not an exact maximum or a production claim. The configured maximum is 20,000 source offsets per 10-second trigger; this admission cap is part of the measured setup.

## Resources and evidence

Spark local[2], 1 GiB driver/executor configuration, 2 GiB container limit; Kafka 1 GiB (512 MiB Java heap); MLflow 768 MiB; dashboard 256 MiB; measurement runner 1.5 GiB. All used base images are digest-pinned and run as linux/arm64. Source, dependencies, image IDs, Docker allocation and resource samples are recorded in the JSON evidence.
Maximum sampled total container memory: **2.698 GiB** across **176 samples**.

Automated successful smoke checks: **2**. Early failed/aborted probe attempts remain listed in the JSON evidence; they are not headline runs.
MLflow primary run: `681ff7f0691f4e48969013be20e5a1d8`. Model bootstrap run: `baf196e0e1fa4a2abbd522130bb83b20`.

Screenshots are saved in `docs/images/`. Raw evidence is retained locally under ignored `results/streaming/` and the primary evidence is also logged to the local MLflow server. No AWS resources, remote cluster or cloud deployment was used.
