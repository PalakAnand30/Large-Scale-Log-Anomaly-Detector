"""Measured, paced local producer/collector experiments; no model fitting or tuning."""

import bisect
import hashlib
import json
import logging
import os
import threading
import time
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

import mlflow
import numpy as np
import requests
from kafka import KafkaConsumer, KafkaProducer, TopicPartition

from ingestion.log_producer import iter_log_events
from streaming_inference.common import HEARTBEAT_SERVICE, epoch, window_key, write_json
from training.metrics import point_metrics

LOGGER = logging.getLogger(__name__)
DETECTORS = {
    "random_forest": ("anomaly_score", "is_anomaly"),
    "ensemble": ("ensemble_score", "ensemble_is_anomaly"),
    "isolation_forest": ("isolation_score", "isolation_is_anomaly"),
    "rule_or": ("rule_or_score", "rule_or_is_anomaly"),
}


def attach_delivery_callback(future, event_id, callback):
    # kafka-python prepends partial arguments; use an explicit closure instead.
    return future.add_callback(lambda metadata: callback(metadata, event_id))


def containing_keys(event):
    base = int(epoch(event["timestamp"]) // 10) * 10
    return [
        (event["run_id"], event["service"], float(start), float(start + 30))
        for start in (base - 20, base - 10, base)
    ]


def expected_windows(events):
    truth = {}
    bursts = {}
    for event in events:
        anomalous = bool(event["ground_truth_anomalous"])
        if anomalous:
            identifier = int(event["burst_id"])
            bursts.setdefault(
                identifier, {"start": epoch(event["timestamp"]), "type": event["anomaly_type"]}
            )
        for key in containing_keys(event):
            window = truth.setdefault(
                key, {"count": 0, "anomaly_count": 0, "burst_ids": set(), "types": set()}
            )
            window["count"] += 1
            window["anomaly_count"] += anomalous
            if anomalous:
                window["burst_ids"].add(int(event["burst_id"]))
                window["types"].add(event["anomaly_type"])
    return truth, bursts


class ResultCollector(threading.Thread):
    def __init__(self, servers, run_id, directory):
        super().__init__(daemon=True)
        self.servers, self.run_id, self.directory = servers, run_id, directory
        self.ready = threading.Event()
        self.stop_event = threading.Event()
        self.lock = threading.Lock()
        self.records = {}
        self.duplicates = 0
        self.error = None

    def run(self):
        consumer = None
        try:
            consumer = KafkaConsumer(
                bootstrap_servers=self.servers,
                group_id=None,
                enable_auto_commit=False,
                value_deserializer=lambda value: json.loads(value),
            )
            parts = [
                TopicPartition("anomaly-results", number)
                for number in sorted(consumer.partitions_for_topic("anomaly-results"))
            ]
            consumer.assign(parts)
            consumer.seek_to_end(*parts)
            for part in parts:
                consumer.position(part)
            with (self.directory / "results.jsonl").open("w") as output:
                self.ready.set()
                while not self.stop_event.is_set():
                    for messages in consumer.poll(timeout_ms=250).values():
                        for message in messages:
                            record = message.value
                            if record.get("run_id") != self.run_id:
                                continue
                            if message.timestamp_type != 1:
                                raise ValueError(
                                    "Result topic must use broker LogAppendTime timestamps"
                                )
                            record["_topic_append_epoch"] = message.timestamp / 1000
                            record["_collector_received_epoch"] = time.time()
                            record["_kafka_partition"] = message.partition
                            record["_kafka_offset"] = message.offset
                            output.write(json.dumps(record) + "\n")
                            output.flush()
                            with self.lock:
                                key = window_key(record)
                                self.duplicates += key in self.records
                                self.records.setdefault(key, record)
        except Exception as error:
            self.error = str(error)
            self.ready.set()
            LOGGER.exception("Result collector failed")
        finally:
            if consumer is not None:
                consumer.close()


class LagMonitor(threading.Thread):
    def __init__(self, servers, directory, state_dir):
        super().__init__(daemon=True)
        self.servers, self.directory, self.state_dir = servers, directory, state_dir
        self.stop_event = threading.Event()
        self.samples = []
        self.error = None

    def run(self):
        consumer = None
        try:
            consumer = KafkaConsumer(
                bootstrap_servers=self.servers, group_id=None, enable_auto_commit=False
            )
            parts = [
                TopicPartition("raw-logs", number)
                for number in sorted(consumer.partitions_for_topic("raw-logs"))
            ]
            with (self.directory / "lag.jsonl").open("w") as output:
                while not self.stop_event.is_set():
                    ends = {
                        str(part.partition): value
                        for part, value in consumer.end_offsets(parts).items()
                    }
                    state = json.loads((self.state_dir / "status.json").read_text())
                    progress = state.get("latest_progress") or {}
                    sources = progress.get("sources", [])
                    source = sources[0] if sources else {}
                    offsets = source.get("endOffset") or {}
                    if isinstance(offsets, str):
                        offsets = json.loads(offsets)
                    consumed = offsets.get("raw-logs", {})
                    sample = {
                        "at_epoch": time.time(),
                        "broker_end_offsets": ends,
                        "source_end_offsets": consumed,
                        "lag_events": sum(
                            max(0, end - int(consumed.get(part, 0))) for part, end in ends.items()
                        ),
                        "source_consumed_total": sum(int(value) for value in consumed.values()),
                        "batch_id": progress.get("batchId"),
                        "batch_num_input_rows": progress.get("numInputRows"),
                        "batch_observed_epoch": progress.get("observed_at_epoch"),
                        "batch_duration_ms": progress.get("durationMs", {}).get("triggerExecution"),
                        "state_rows_dropped_by_watermark": sum(
                            item.get("numRowsDroppedByWatermark", 0)
                            for item in progress.get("stateOperators", [])
                        ),
                    }
                    self.samples.append(sample)
                    output.write(json.dumps(sample) + "\n")
                    output.flush()
                    self.stop_event.wait(2)
        except Exception as error:
            self.error = str(error)
            LOGGER.exception("Lag monitor failed")
        finally:
            if consumer is not None:
                consumer.close()


def load_summary(samples, start_epoch, stop_epoch, target_rate, offered_rate, trigger=10):
    warmup = min(30, (stop_epoch - start_epoch) / 3)
    steady = [row for row in samples if start_epoch + warmup <= row["at_epoch"] <= stop_epoch]
    if len(steady) < 3:
        return {"stable": False, "reason": "insufficient steady-state samples"}
    times = np.array([row["at_epoch"] - start_epoch for row in steady])
    lags = np.array([row["lag_events"] for row in steady])
    bins = {}
    batches = {}
    for row in steady:
        bucket = int((row["at_epoch"] - start_epoch) // trigger)
        bins[bucket] = min(bins.get(bucket, row["lag_events"]), row["lag_events"])
        if row["batch_id"] is not None:
            batches[row["batch_id"]] = row
    envelope_slope = (
        float(np.polyfit(list(bins), list(bins.values()), 1)[0] / trigger)
        if len(bins) > 1
        else None
    )
    progress_rows = sorted(batches.values(), key=lambda row: row["at_epoch"])
    processed_rate = None
    if len(progress_rows) > 1:
        first, last = progress_rows[0], progress_rows[-1]
        elapsed = last["batch_observed_epoch"] - first["batch_observed_epoch"]
        if elapsed > 0:
            processed_rate = (
                last["source_consumed_total"] - first["source_consumed_total"]
            ) / elapsed
    stable = (
        envelope_slope is not None
        and envelope_slope <= target_rate * 0.05
        and offered_rate >= target_rate * 0.95
    )
    return {
        "stable": bool(stable),
        "criterion": "achieved offered rate >=95% of target and lag minimum-envelope growth <=5% of target",
        "warmup_seconds_excluded": warmup,
        "steady_samples": len(steady),
        "raw_lag_slope_events_per_second": float(np.polyfit(times, lags, 1)[0]),
        "lag_minimum_envelope_slope_events_per_second": envelope_slope,
        "lag_minimum_by_trigger_bucket": bins,
        "maximum_lag_events": int(lags.max()),
        "p95_lag_events": float(np.quantile(lags, 0.95)),
        "steady_input_processing_events_per_second": processed_rate,
    }


def measured_metrics(events, records, truth, bursts):
    missing = set(truth) - set(records)
    matched = [key for key in truth if key in records]
    mismatches = [
        key
        for key in matched
        if truth[key]["count"] != records[key]["request_count"]
        or bool(truth[key]["anomaly_count"]) != bool(records[key]["label"])
    ]
    y = np.array([int(truth[key]["anomaly_count"] > 0) for key in matched])
    output = {
        "expected_windows": len(truth),
        "received_unique_windows": len(records),
        "missing_windows": len(missing),
        "ground_truth_window_mismatches": len(mismatches),
        "detectors": {},
    }
    for name, (score_col, flag_col) in DETECTORS.items():
        scores = np.array([records[key][score_col] for key in matched])
        flags = np.array([records[key][flag_col] for key in matched], dtype=bool)
        points = point_metrics(y, scores, flags) if len(matched) else None
        detected = {}
        for key, flagged in zip(matched, flags, strict=True):
            if flagged:
                for identifier in truth[key]["burst_ids"]:
                    detected[identifier] = min(
                        detected.get(identifier, float("inf")), records[key]["_topic_append_epoch"]
                    )
        delays = [
            detected[identifier] - burst["start"]
            for identifier, burst in bursts.items()
            if identifier in detected
        ]
        output["detectors"][name] = {
            "window_metrics_observed_only": points,
            "eligible_bursts": len(bursts),
            "detected_bursts": len(delays),
            "missed_bursts": len(bursts) - len(delays),
            "median_time_to_detect_seconds_detected_only": float(np.median(delays))
            if delays
            else None,
            "p95_time_to_detect_seconds_detected_only": float(np.quantile(delays, 0.95))
            if delays
            else None,
        }
    latencies = []
    for event in events:
        arrivals = [
            records[key]["_topic_append_epoch"] for key in containing_keys(event) if key in records
        ]
        if arrivals:
            latencies.append(min(arrivals) - epoch(event["timestamp"]))
    if latencies and min(latencies) < 0:
        raise ValueError("Negative end-to-end latency: clocks or event timestamps are inconsistent")
    output["event_to_first_final_result_latency"] = {
        "definition": "event timestamp to broker LogAppendTime of earliest finalized containing service/window",
        "events_with_result": len(latencies),
        "events_without_result": len(events) - len(latencies),
        "p50_seconds": float(np.median(latencies)) if latencies else None,
        "p95_seconds": float(np.quantile(latencies, 0.95)) if latencies else None,
    }
    return output


def replay_check(directory, records):
    """Score the exact captured events in batch using the same frozen models."""
    from feature_engineering.features import (
        FEATURE_COLUMNS,
        compute_windowed_features,
        parse_raw_logs,
    )
    from feature_engineering.spark import local_spark_session
    from streaming_inference.common import STREAM_SCHEMA
    from streaming_inference.streaming_pipeline_infer import (
        load_frozen_detectors,
        score_window_batch,
    )

    spark = local_spark_session("log-anomaly-stream-replay-check")
    spark.sparkContext.setLogLevel("ERROR")
    try:
        raw = spark.read.schema(STREAM_SCHEMA).json(str(directory / "produced.jsonl"))
        features = compute_windowed_features(
            parse_raw_logs(raw), group_columns=("run_id", "service"), include_event_metadata=True
        )
        replayed = {
            window_key(row): row for row in score_window_batch(features, load_frozen_detectors())
        }
        missing = set(replayed) - set(records)
        extra = set(records) - set(replayed)
        common = set(replayed) & set(records)
        differences = {
            feature: max(
                (abs(replayed[key][feature] - records[key][feature]) for key in common), default=0
            )
            for feature in FEATURE_COLUMNS
        }
        score_differences = {}
        flag_differences = {}
        offline = {}
        for detector, (score, flag) in DETECTORS.items():
            score_differences[detector] = max(
                (abs(replayed[key][score] - records[key][score]) for key in common), default=0
            )
            flag_differences[detector] = sum(
                replayed[key][flag] != records[key][flag] for key in common
            )
            offline[detector] = point_metrics(
                [replayed[key]["label"] for key in replayed],
                [replayed[key][score] for key in replayed],
                [replayed[key][flag] for key in replayed],
            )
        result = {
            "batch_windows": len(replayed),
            "missing_online_windows": len(missing),
            "extra_online_windows": len(extra),
            "maximum_absolute_feature_differences": differences,
            "maximum_absolute_score_differences": score_differences,
            "prediction_flag_differences": flag_differences,
            "batch_metrics_on_exact_captured_stream": offline,
            "feature_absolute_tolerance": 1e-9,
            "passed": not missing
            and not extra
            and all(value <= 1e-9 for value in differences.values())
            and all(value <= 1e-9 for value in score_differences.values())
            and not any(flag_differences.values()),
        }
        write_json(directory / "batch_replay_check.json", result)
        return result
    finally:
        spark.stop()


def run_experiment(
    *,
    mode,
    rate,
    duration,
    seed,
    anomaly_probability=0.002,
    replay=False,
    evidence_dir=Path("/evidence"),
    state_dir=Path("/state"),
    drain_timeout=240,
):
    if rate <= 0 or duration <= 0 or not np.isfinite([rate, duration]).all():
        raise ValueError("Rate and duration must be finite and positive")
    if int(rate * duration) < 1:
        raise ValueError("Experiment must produce at least one event")
    run_id = f"{mode}-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')}-s{seed}"
    directory = evidence_dir / run_id
    directory.mkdir(parents=True)
    servers = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
    requests.get("http://dashboard:8080/ready", timeout=5).raise_for_status()
    requests.get(os.environ["MLFLOW_TRACKING_URI"] + "/health", timeout=5).raise_for_status()
    if not json.loads((state_dir / "status.json").read_text()).get("active"):
        raise RuntimeError("Streaming query is not active")
    collector = ResultCollector(servers, run_id, directory)
    monitor = LagMonitor(servers, directory, state_dir)
    collector.start()
    if not collector.ready.wait(30) or collector.error:
        raise RuntimeError(f"Result collector failed to initialize: {collector.error}")
    monitor.start()
    producer = KafkaProducer(
        bootstrap_servers=servers,
        acks="all",
        retries=5,
        linger_ms=5,
        batch_size=65536,
        max_in_flight_requests_per_connection=1,
        value_serializer=lambda value: json.dumps(value).encode(),
        key_serializer=lambda key: key.encode(),
    )
    ack_lock = threading.Lock()
    ack_offsets = {}
    errors = []
    expected_events = int(rate * duration)
    start_epoch, start_monotonic = time.time(), time.monotonic()
    manifest = {
        "run_id": run_id,
        "mode": mode,
        "seed": seed,
        "target_events_per_second": rate,
        "duration_seconds": duration,
        "expected_events": expected_events,
        "anomaly_probability_per_normal_state_event": anomaly_probability,
        "burst_duration_events_inclusive": [20, 60],
        "event_clock": "actual UTC immediately before send, shared Docker VM clock",
        "start_epoch": start_epoch,
        "trigger_seconds": 10,
        "watermark_seconds": 5,
        "max_offsets_per_trigger": 20000,
    }
    write_json(directory / "manifest.json", manifest)
    LOGGER.info("Starting %s: seed=%s rate=%s duration=%ss", run_id, seed, rate, duration)
    try:
        with (directory / "acks.jsonl").open("w") as ack_file:

            def acknowledged(metadata, event_id):
                record = {
                    "event_id": event_id,
                    "partition": metadata.partition,
                    "offset": metadata.offset,
                    "acknowledged_at_epoch": time.time(),
                }
                with ack_lock:
                    ack_offsets.setdefault(str(metadata.partition), []).append(metadata.offset)
                    ack_file.write(json.dumps(record) + "\n")

            def failed(error):
                with ack_lock:
                    errors.append(str(error))

            with (directory / "produced.jsonl").open("w") as raw_file:
                for index, event in enumerate(
                    iter_log_events(
                        expected_events,
                        seed=seed,
                        anomaly_probability=anomaly_probability,
                        events_per_second=rate,
                        start_time=datetime.now(timezone.utc).isoformat(),
                    )
                ):
                    delay = start_monotonic + index / rate - time.monotonic()
                    if delay > 0:
                        time.sleep(delay)
                    event["timestamp"] = datetime.now(timezone.utc).isoformat()
                    event["run_id"] = run_id
                    raw_file.write(json.dumps(event) + "\n")
                    future = producer.send("raw-logs", key=event["service"], value=event)
                    attach_delivery_callback(future, index, acknowledged).add_errback(failed)
                    if collector.error or monitor.error:
                        raise RuntimeError(f"Observer failure: {collector.error or monitor.error}")
                    if index and index % max(1, int(rate * 30)) == 0:
                        LOGGER.info("%s: produced %s/%s events", run_id, index, expected_events)
            time.sleep(max(0, start_monotonic + duration - time.monotonic()))
            stop_epoch = time.time()
            producer.flush(timeout=60)
            ack_file.flush()
        acknowledged_count = sum(len(values) for values in ack_offsets.values())
        if errors or acknowledged_count != expected_events:
            raise RuntimeError(
                f"Kafka delivery failed: {acknowledged_count}/{expected_events}; {errors}"
            )
        events = [
            json.loads(line) for line in (directory / "produced.jsonl").read_text().splitlines()
        ]
        truth, bursts = expected_windows(events)
        deadline = time.monotonic() + drain_timeout
        while time.monotonic() < deadline:
            with collector.lock:
                complete = set(truth).issubset(collector.records)
            if complete:
                break
            if collector.error or monitor.error:
                raise RuntimeError(f"Observer failure: {collector.error or monitor.error}")
            # A separate service advances real event time after production stops.
            # It enters the watermark aggregation, then is excluded from scored outputs.
            heartbeat = {
                "run_id": run_id,
                "event_id": -1,
                "timestamp": datetime.now(timezone.utc).isoformat(),
                "service": HEARTBEAT_SERVICE,
                "level": "INFO",
                "status_code": 200,
                "latency_ms": 0,
                "message": "watermark clock",
                "template_id": 0,
                "ground_truth_anomalous": False,
                "anomaly_type": "normal",
                "burst_id": None,
            }
            producer.send("raw-logs", key=HEARTBEAT_SERVICE, value=heartbeat).get(timeout=30)
            time.sleep(1)
        final_epoch = time.time()
    finally:
        producer.close(timeout=30)
        collector.stop_event.set()
        monitor.stop_event.set()
        collector.join(timeout=5)
        monitor.join(timeout=5)
    if collector.error or monitor.error:
        raise RuntimeError(f"Observer failure: {collector.error or monitor.error}")
    records = collector.records.copy()
    metrics = measured_metrics(events, records, truth, bursts)
    offered_rate = expected_events / (stop_epoch - start_epoch)
    metrics.update(
        manifest=manifest,
        input_events=expected_events,
        kafka_acknowledged_events=acknowledged_count,
        observed_production_seconds=stop_epoch - start_epoch,
        achieved_offered_events_per_second=offered_rate,
        completion_seconds_including_drain=final_epoch - start_epoch,
        duplicate_result_messages=collector.duplicates,
        observed_anomaly_event_counts=dict(Counter(event["anomaly_type"] for event in events)),
        positive_window_rate=sum(value["anomaly_count"] > 0 for value in truth.values())
        / len(truth),
        lag=load_summary(monitor.samples, start_epoch, stop_epoch, rate, offered_rate),
    )
    state = json.loads((state_dir / "status.json").read_text())
    source_offsets = ((state.get("latest_progress") or {}).get("sources") or [{}])[0].get(
        "endOffset"
    ) or {}
    if isinstance(source_offsets, str):
        source_offsets = json.loads(source_offsets)
    source_offsets = source_offsets.get("raw-logs", {})
    consumed = sum(
        bisect.bisect_left(sorted(values), int(source_offsets.get(part, 0)))
        for part, values in ack_offsets.items()
    )
    metrics["input_events_confirmed_consumed_by_source_offsets"] = consumed
    metrics["delivery_and_window_integrity_passed"] = (
        consumed == expected_events
        and metrics["missing_windows"] == 0
        and metrics["ground_truth_window_mismatches"] == 0
        and metrics["event_to_first_final_result_latency"]["events_without_result"] == 0
    )
    if replay:
        metrics["batch_replay"] = replay_check(directory, records)
    metrics["passed"] = metrics["delivery_and_window_integrity_passed"] and (
        not replay or metrics["batch_replay"]["passed"]
    )
    metrics["evidence_files"] = {
        name: {
            "path": str(directory / name),
            "sha256": hashlib.sha256((directory / name).read_bytes()).hexdigest(),
        }
        for name in ("manifest.json", "produced.jsonl", "acks.jsonl", "results.jsonl", "lag.jsonl")
    }
    mlflow.set_tracking_uri(os.environ["MLFLOW_TRACKING_URI"])
    client = mlflow.tracking.MlflowClient()
    experiment = client.get_experiment_by_name("log-anomaly-local-streaming")
    run = client.create_run(
        experiment.experiment_id,
        start_time=int(start_epoch * 1000),
        tags={"phase": "C", "experiment_run_id": run_id},
        run_name=run_id,
    )
    metrics["mlflow_run_id"] = run.info.run_id
    for key, value in manifest.items():
        client.log_param(run.info.run_id, key, value)
    for name, item in metrics["detectors"].items():
        if item["window_metrics_observed_only"]:
            for key, value in item["window_metrics_observed_only"].items():
                if value is not None:
                    client.log_metric(run.info.run_id, f"{name}_{key}", value)
    for key in ("p50_seconds", "p95_seconds"):
        value = metrics["event_to_first_final_result_latency"][key]
        if value is not None:
            client.log_metric(run.info.run_id, f"event_latency_{key}", value)
    client.log_metric(run.info.run_id, "achieved_offered_events_per_second", offered_rate)
    client.log_metric(
        run.info.run_id,
        "lag_minimum_envelope_slope",
        metrics["lag"].get("lag_minimum_envelope_slope_events_per_second", 0) or 0,
    )
    write_json(directory / "summary.json", metrics)
    client.log_artifact(run.info.run_id, str(directory / "summary.json"))
    if mode in ("primary", "smoke"):
        for name in metrics["evidence_files"]:
            client.log_artifact(run.info.run_id, str(directory / name), "evidence")
        if replay:
            client.log_artifact(run.info.run_id, str(directory / "batch_replay_check.json"))
    client.set_terminated(
        run.info.run_id,
        status="FINISHED" if metrics["passed"] else "FAILED",
        end_time=int(time.time() * 1000),
    )
    LOGGER.info(
        "%s finished: integrity=%s windows=%s/%s",
        run_id,
        metrics["passed"],
        metrics["received_unique_windows"],
        metrics["expected_windows"],
    )
    return metrics
