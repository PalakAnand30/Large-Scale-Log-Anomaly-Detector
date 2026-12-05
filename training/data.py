"""Load verified Phase A features and attach evaluation-only burst/type metadata."""

import hashlib
import json
from pathlib import Path

import pandas as pd
from pyspark.sql import functions as F

from feature_engineering.features import (
    RAW_LOG_SCHEMA,
    SLIDE_DURATION,
    WINDOW_DURATION,
    parse_raw_logs,
)

ANOMALY_TYPES = ("error_spike", "latency_spike", "rare_template_burst")
KEY_COLUMNS = ["service", "window_start", "window_end"]


def load_evaluation_data(spark, manifest_path=Path("data/manifest.json")):
    manifest = json.loads(manifest_path.read_text())
    digest = hashlib.sha256()
    raw_path = Path(manifest["raw_file"])
    with raw_path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    if digest.hexdigest() != manifest["sha256"]:
        raise ValueError("dataset does not match the saved manifest")
    raw = parse_raw_logs(spark.read.schema(RAW_LOG_SCHEMA).json(str(raw_path)))
    metadata = (
        raw.groupBy(F.window("event_time", WINDOW_DURATION, SLIDE_DURATION), "service")
        .agg(
            *[
                F.sum(F.when(F.col("anomaly_type") == kind, 1).otherwise(0)).alias(f"type_{kind}")
                for kind in ANOMALY_TYPES
            ],
            F.collect_set("burst_id").alias("burst_ids"),
        )
        .withColumn("window_start", F.col("window.start"))
        .withColumn("window_end", F.col("window.end"))
        .drop("window")
    )
    features = spark.read.parquet(manifest["feature_table"])
    frame = features.join(metadata, KEY_COLUMNS, "inner").toPandas()
    frame = frame.sort_values(["window_start", "service"]).reset_index(drop=True)
    for name in ("window_start", "window_end"):
        frame[name] = pd.to_datetime(frame[name])
    if len(frame) != manifest["number_of_windows"] or frame.duplicated(KEY_COLUMNS).any():
        raise ValueError("feature/metadata row identity or count mismatch")
    if int(frame.label.sum()) != manifest["positive_windows"]:
        raise ValueError("feature label totals differ from the manifest")
    # Persisted identity derives from natural keys, not a partition-dependent Spark ID.
    frame["row_key"] = [
        json.dumps([row.service, row.window_start.isoformat(), row.window_end.isoformat()])
        for row in frame.itertuples()
    ]
    bursts = (
        raw.filter(F.col("burst_id").isNotNull())
        .groupBy("burst_id", "anomaly_type")
        .agg(
            F.min("event_time").alias("burst_start"),
            F.max("event_time").alias("burst_end"),
        )
        .toPandas()
    )
    return frame, bursts, manifest


def per_type_mask(frame, anomaly_type):
    """Pure-type windows plus entirely normal controls; exclude other/mixed types."""
    other = [f"type_{kind}" for kind in ANOMALY_TYPES if kind != anomaly_type]
    return (frame[other].sum(axis=1) == 0) & (
        (frame[f"type_{anomaly_type}"] > 0) | (frame.label == 0)
    )
