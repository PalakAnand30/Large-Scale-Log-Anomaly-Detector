"""Local Kafka → finalized shared Spark windows → frozen detectors → Kafka.

Append output emits a window after its end and the event-time watermark. Kafka
writes are at least once; deterministic keys let the collector/dashboard deduplicate.
No model is fitted or threshold tuned in this process.
"""

import json
import logging
import os
import threading
import time
from pathlib import Path

import mlflow
import mlflow.pyfunc
import mlflow.sklearn
import numpy as np
import pandas as pd
from kafka import KafkaProducer
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQueryListener

from feature_engineering.features import (
    FEATURE_COLUMNS,
    assemble_feature_vector,
    compute_windowed_features,
    parse_raw_logs,
)
from feature_engineering.spark import local_spark_session
from streaming_inference.common import (
    HEARTBEAT_SERVICE,
    STREAM_SCHEMA,
    iso_time,
    window_key,
    write_json,
)
from training.baselines import or_scores

LOGGER = logging.getLogger(__name__)
STATE_DIR = Path(os.environ.get("STATE_DIR", "/state"))
EVIDENCE_DIR = Path(os.environ.get("EVIDENCE_DIR", "/evidence"))


class ProgressRecorder(StreamingQueryListener):
    def __init__(self):
        super().__init__()
        self.lock = threading.Lock()
        self.latest = None

    def onQueryStarted(self, event):
        pass

    def onQueryIdle(self, event):
        pass

    def onQueryTerminated(self, event):
        pass

    def onQueryProgress(self, event):
        progress = json.loads(event.progress.json)
        progress["observed_at_epoch"] = time.time()
        with self.lock:
            self.latest = progress
            EVIDENCE_DIR.mkdir(parents=True, exist_ok=True)
            with (EVIDENCE_DIR / "query_progress.jsonl").open("a") as output:
                output.write(json.dumps(progress) + "\n")


def load_frozen_detectors():
    mlflow.set_tracking_uri(os.environ["MLFLOW_TRACKING_URI"])
    state = json.loads((STATE_DIR / "model_state.json").read_text())
    selected = mlflow.pyfunc.load_model(
        "models:/log-anomaly-selected@validated"
    ).unwrap_python_model()
    ensemble = mlflow.pyfunc.load_model(
        "models:/log-anomaly-ensemble@evaluated"
    ).unwrap_python_model()
    for name, model in selected.models.items():
        if model.stages[0].uid != ensemble.models[name].stages[0].uid:
            raise ValueError("Registered selected/ensemble components disagree")
    isolation = mlflow.sklearn.load_model(
        f"runs:/{state['bootstrap_run_id']}/serving_bundle/isolation_forest_model"
    )
    manifest = state["manifest"]
    if not np.isclose(selected.threshold, manifest["selected_threshold"]):
        raise ValueError("Registered threshold does not match frozen Phase B evidence")
    return {
        "models": ensemble.models,
        "selected_names": selected.component_names,
        "selected_threshold": selected.threshold,
        "ensemble_threshold": ensemble.threshold,
        "isolation_forest": isolation,
        "manifest": manifest,
        "bootstrap_run_id": state["bootstrap_run_id"],
    }


def score_window_batch(batch_df, detectors):
    """Keep natural identities/metadata while using the same component probability mean."""
    scored = assemble_feature_vector(batch_df)
    score_names = []
    for name, model in detectors["models"].items():
        column = f"score_{name}"
        scored = (
            model.transform(scored)
            .withColumn(column, vector_to_array("probability")[1])
            .drop("probability", "rawPrediction", "prediction")
        )
        score_names.append(column)
    scored = scored.withColumn(
        "ensemble_score", sum(F.col(name) for name in score_names) / len(score_names)
    )
    selected_columns = [F.col(f"score_{name}") for name in detectors["selected_names"]]
    scored = scored.withColumn("anomaly_score", sum(selected_columns) / len(selected_columns))
    columns = [
        "run_id",
        "service",
        "window_start",
        "window_end",
        "first_event_time",
        "last_event_time",
        *FEATURE_COLUMNS,
        "label",
        "label_majority",
        "anomalous_event_count",
        "anomaly_fraction",
        "anomaly_score",
        "ensemble_score",
        *score_names,
    ]
    rows = [row.asDict() for row in scored.select(columns).collect()]
    if not rows:
        return []
    feature_frame = pd.DataFrame(rows)[FEATURE_COLUMNS]
    isolation_scores = -detectors["isolation_forest"].score_samples(feature_frame)
    rule_scores = or_scores(
        feature_frame, detectors["manifest"]["rule_or_parameters"]["feature_thresholds"]
    )
    for row, isolation_score, rule_score in zip(rows, isolation_scores, rule_scores, strict=True):
        for column in ("window_start", "window_end", "first_event_time", "last_event_time"):
            row[column] = iso_time(row[column])
        row.update(
            is_anomaly=bool(row["anomaly_score"] >= detectors["selected_threshold"]),
            ensemble_is_anomaly=bool(row["ensemble_score"] >= detectors["ensemble_threshold"]),
            isolation_score=float(isolation_score),
            isolation_is_anomaly=bool(
                isolation_score >= detectors["manifest"]["isolation_forest_threshold"]
            ),
            rule_or_score=float(rule_score),
            rule_or_is_anomaly=bool(rule_score > 0),
            selected_threshold=detectors["selected_threshold"],
            ensemble_threshold=detectors["ensemble_threshold"],
            selected_model=detectors["manifest"]["selected_name"],
            model_bootstrap_run_id=detectors["bootstrap_run_id"],
            finalized=True,
        )
    return rows


def publish_batch(batch_df, epoch_id, detectors, producer):
    batch_df.persist()
    try:
        rows = score_window_batch(batch_df.filter(F.col("service") != HEARTBEAT_SERVICE), detectors)
        for row in rows:
            row["epoch_id"] = epoch_id
            row["published_at_epoch"] = time.time()
            producer.send("anomaly-results", key=json.dumps(window_key(row)), value=row).get(
                timeout=30
            )
        producer.flush()
        LOGGER.info("epoch=%s finalized_windows=%s", epoch_id, len(rows))
    finally:
        batch_df.unpersist()


def main():
    STATE_DIR.mkdir(parents=True, exist_ok=True)
    EVIDENCE_DIR.mkdir(parents=True, exist_ok=True)
    spark = local_spark_session("log-anomaly-local-streaming")
    spark.sparkContext.setLogLevel("WARN")
    trigger = int(os.environ.get("TRIGGER_SECONDS", "10"))
    watermark = int(os.environ.get("WATERMARK_SECONDS", "5"))
    recorder = ProgressRecorder()
    spark.streams.addListener(recorder)
    producer = None
    query = None
    try:
        detectors = load_frozen_detectors()
        servers = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
        producer = KafkaProducer(
            bootstrap_servers=servers,
            acks="all",
            retries=5,
            max_in_flight_requests_per_connection=1,
            value_serializer=lambda value: json.dumps(value).encode(),
            key_serializer=lambda key: key.encode(),
        )
        source = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", servers)
            .option("subscribe", "raw-logs")
            .option("startingOffsets", "earliest")
            .option("maxOffsetsPerTrigger", os.environ.get("MAX_OFFSETS_PER_TRIGGER", "20000"))
            .option("failOnDataLoss", "true")
            .load()
        )
        parsed = parse_raw_logs(
            source.select(
                F.from_json(F.col("value").cast("string"), STREAM_SCHEMA).alias("event")
            ).select("event.*")
        )
        features = compute_windowed_features(
            parsed,
            watermark=f"{watermark} seconds",
            group_columns=("run_id", "service"),
            include_event_metadata=True,
        )
        query = (
            features.writeStream.outputMode("append")
            .foreachBatch(lambda frame, epoch: publish_batch(frame, epoch, detectors, producer))
            .trigger(processingTime=f"{trigger} seconds")
            .option(
                "checkpointLocation", os.environ.get("CHECKPOINT_LOCATION", "/state/checkpoints")
            )
            .start()
        )
        LOGGER.info("Streaming query started: %s", query.id)
        while query.isActive:
            with recorder.lock:
                latest = recorder.latest
            write_json(
                STATE_DIR / "status.json",
                {
                    "active": True,
                    "query_id": str(query.id),
                    "updated_at_epoch": time.time(),
                    "trigger_seconds": trigger,
                    "watermark_seconds": watermark,
                    "latest_progress": latest,
                },
            )
            query.awaitTermination(5)
    finally:
        write_json(STATE_DIR / "status.json", {"active": False, "updated_at_epoch": time.time()})
        if query is not None and query.isActive:
            query.stop()
        if producer is not None:
            producer.close()
        spark.stop()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
    main()
