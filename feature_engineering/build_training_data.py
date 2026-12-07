"""Build seeded JSONL events, a Spark window table, and a verifiable manifest.

Run from the repository root with `make data`. No Kafka, MLflow, or Docker is needed.
"""

import argparse
import hashlib
import json
import logging
import platform
import time
from collections import Counter
from pathlib import Path

from pyspark.sql import functions as F

from feature_engineering.features import (
    FEATURE_COLUMNS,
    RAW_LOG_SCHEMA,
    SLIDE_DURATION,
    WINDOW_DURATION,
    compute_windowed_features,
    parse_raw_logs,
)
from feature_engineering.spark import SPARK_CONFIG, local_spark_session
from ingestion.log_producer import (
    DEFAULT_START_TIME,
    GENERATOR_VERSION,
    AnomalyMode,
    iter_log_events,
)

logger = logging.getLogger(__name__)
OUTPUT_DIR = Path("data")


def generate_offline_dataset(
    n_events: int, anomaly_probability: float = 0.002, **settings
) -> list[dict]:
    """Small-fixture convenience wrapper around the same source as the live producer."""
    return list(iter_log_events(n_events, anomaly_probability=anomaly_probability, **settings))


def write_jsonl(events, path: Path) -> dict:
    """Write in deterministic order and collect counts without retaining events in memory."""
    path.parent.mkdir(parents=True, exist_ok=True)
    digest = hashlib.sha256()
    counts = Counter({mode.value: 0 for mode in AnomalyMode})
    bursts = {mode.value: set() for mode in AnomalyMode if mode != AnomalyMode.NORMAL}
    event_count = 0
    first_time = last_time = None
    with path.open("wb") as handle:
        for event in events:
            encoded = (json.dumps(event, sort_keys=True, separators=(",", ":")) + "\n").encode()
            handle.write(encoded)
            digest.update(encoded)
            counts[event["anomaly_type"]] += 1
            if event["ground_truth_anomalous"]:
                bursts[event["anomaly_type"]].add(event["burst_id"])
            first_time = first_time or event["timestamp"]
            last_time = event["timestamp"]
            event_count += 1
    return {
        "event_count": event_count,
        "normal_event_count": counts[AnomalyMode.NORMAL.value],
        "counts_per_anomaly_type": {mode: counts[mode] for mode in bursts},
        "bursts_per_anomaly_type": {mode: len(ids) for mode, ids in bursts.items()},
        "first_event_time": first_time,
        "last_event_time": last_time,
        "sha256": digest.hexdigest(),
        "file_size_bytes": path.stat().st_size,
    }


def build_dataset(
    *,
    n_events: int = 200_000,
    seed: int = 42,
    anomaly_probability: float = 0.002,
    events_per_second: float = 2.0,
    start_time: str = DEFAULT_START_TIME,
    output_dir: Path = OUTPUT_DIR,
    results_dir: Path = Path("results"),
    spark=None,
) -> dict:
    if n_events <= 0:
        raise ValueError("n_events must be positive for a feature dataset")
    started = time.perf_counter()
    raw_path = output_dir / "raw_logs" / "synthetic_logs.jsonl"
    summary = write_jsonl(
        iter_log_events(
            n_events,
            seed=seed,
            anomaly_probability=anomaly_probability,
            events_per_second=events_per_second,
            start_time=start_time,
        ),
        raw_path,
    )
    generated = time.perf_counter()
    owns_spark = spark is None
    spark = spark or local_spark_session("log-anomaly-phase-a-data")
    spark.sparkContext.setLogLevel("WARN")
    windowed = None
    try:
        raw = spark.read.schema(RAW_LOG_SCHEMA).json(str(raw_path))
        windowed = compute_windowed_features(parse_raw_logs(raw)).cache()
        stats = (
            windowed.agg(
                F.count("*").alias("number_of_windows"),
                F.sum("label").alias("positive_windows"),
                F.avg("label").alias("positive_rate"),
                F.sum("label_majority").alias("majority_positive_windows"),
                F.avg("label_majority").alias("majority_positive_rate"),
            )
            .first()
            .asDict()
        )
        feature_path = output_dir / "window_features.parquet"
        windowed.write.mode("overwrite").parquet(str(feature_path))
        code_hashes = {
            str(path): hashlib.sha256(path.read_bytes()).hexdigest()
            for path in (
                Path("ingestion/log_producer.py"),
                Path("feature_engineering/features.py"),
                Path("feature_engineering/build_training_data.py"),
            )
        }
        manifest = {
            "schema_version": 1,
            "generator_version": GENERATOR_VERSION,
            "seed": seed,
            "anomaly_probability": anomaly_probability,
            "generator_settings": {
                "events_per_second": events_per_second,
                "start_time": start_time,
                "transition_unit": "one tick per event",
                "burst_duration_ticks_inclusive": [20, 60],
                "normal_error_probability": 0.02,
                "error_burst_error_probability": 0.7,
                "rare_burst_template_probability": 0.5,
                "anomaly_types": [mode.value for mode in AnomalyMode if mode != AnomalyMode.NORMAL],
            },
            "raw_file": str(raw_path),
            "feature_table": str(feature_path),
            **summary,
            **stats,
            "window_duration": WINDOW_DURATION,
            "slide_duration": SLIDE_DURATION,
            "label_definition": "positive if any event in the service/window has ground_truth_anomalous=true",
            "majority_label_definition": "positive if at least 50% of events in the service/window are anomalous",
            "feature_columns": FEATURE_COLUMNS,
            "spark_config": SPARK_CONFIG,
            "runtime": {
                "python": platform.python_version(),
                "spark": spark.version,
                "java": spark.sparkContext._jvm.java.lang.System.getProperty("java.version"),
                "architecture": platform.machine(),
            },
            "source_sha256": code_hashes,
            "dependency_lock_sha256": hashlib.sha256(Path("uv.lock").read_bytes()).hexdigest(),
        }
        (output_dir / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
        results_dir.mkdir(parents=True, exist_ok=True)
        evidence = {
            "phase": "A",
            "dataset": manifest,
            "measured_seconds": {
                "event_generation": generated - started,
                "total_including_spark": time.perf_counter() - started,
            },
            "evaluation_performed": False,
        }
        (results_dir / "dataset_metrics.json").write_text(json.dumps(evidence, indent=2) + "\n")
        return manifest
    finally:
        if windowed is not None:
            windowed.unpersist()
        if owns_spark:
            spark.stop()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--n-events", type=int, default=200_000)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--anomaly-prob", type=float, default=0.002)
    parser.add_argument("--event-rate", type=float, default=2.0)
    parser.add_argument("--start-time", default=DEFAULT_START_TIME)
    parser.add_argument("--output-dir", type=Path, default=OUTPUT_DIR)
    args = parser.parse_args()
    manifest = build_dataset(
        n_events=args.n_events,
        seed=args.seed,
        anomaly_probability=args.anomaly_prob,
        events_per_second=args.event_rate,
        start_time=args.start_time,
        output_dir=args.output_dir,
    )
    print(json.dumps(manifest, indent=2))


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
    main()
