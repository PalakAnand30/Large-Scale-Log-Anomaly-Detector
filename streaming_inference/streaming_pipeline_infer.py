"""
Phase 5 -- Real-time inference integration.

Extends Phase 3's streaming pipeline by loading the three trained ensemble component
models (Logistic Regression, Random Forest, GBT -- the same models trained and logged
in Phase 4) from the MLflow Model Registry / tracking server, scoring every streaming
micro-batch with all three, and combining them via the same soft-vote logic used during
offline evaluation in Phase 4. Results are written to the `anomaly-results` Kafka topic
for the Flask dashboard (Phase 6) to consume.

Design note: Spark ML doesn't provide a native "multi-model ensemble" Estimator that
can be logged and loaded as a single artifact, so this script loads the three
component models independently (by run ID, looked up from the parent training run's
tags) and re-implements the same soft-vote combination used in training/train_ensemble.py.
Keeping the vote logic identical between training-time evaluation and serving-time
inference is exactly the kind of subtle thing this comment exists to call out -- if you
modify the soft-vote weighting in one place, modify it in the other.

Run with:
    spark-submit \
        --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
        streaming_inference/streaming_pipeline_infer.py
"""

import logging
import os
import pathlib
import sys

import mlflow
import mlflow.spark
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from feature_engineering.features import (  # noqa: E402
    RAW_LOG_SCHEMA,
    assemble_feature_vector,
    compute_windowed_features,
    parse_raw_logs,
)
from feature_engineering.spark import local_spark_session  # noqa: E402

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
logger = logging.getLogger("streaming_pipeline_infer")

KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
RAW_LOGS_TOPIC = os.environ.get("RAW_LOGS_TOPIC", "raw-logs")
ANOMALY_RESULTS_TOPIC = os.environ.get("ANOMALY_RESULTS_TOPIC", "anomaly-results")

MLFLOW_TRACKING_URI = os.environ.get("MLFLOW_TRACKING_URI", "http://localhost:5000")
MODEL_REGISTRY_NAME = "log-anomaly-ensemble"
ENSEMBLE_RUN_TAG_PARENT = "ensemble_training_run"  # run_name set in training/train_ensemble.py


def build_spark_session() -> SparkSession:
    return local_spark_session("log-anomaly-streaming-infer")


def load_ensemble_components():
    """Finds the most recent successful 'ensemble_training_run' in MLflow and loads
    its three component models (logistic_regression, random_forest, gbt) as Spark ML
    PipelineModels ready for .transform()."""
    mlflow.set_tracking_uri(MLFLOW_TRACKING_URI)
    client = mlflow.tracking.MlflowClient()

    experiment = client.get_experiment_by_name("log-anomaly-detector")
    if experiment is None:
        raise RuntimeError(
            "MLflow experiment 'log-anomaly-detector' not found -- run training/train_ensemble.py first."
        )

    runs = client.search_runs(
        experiment_ids=[experiment.experiment_id],
        filter_string=f"tags.mlflow.runName = '{ENSEMBLE_RUN_TAG_PARENT}'",
        order_by=["start_time DESC"],
        max_results=1,
    )
    if not runs:
        raise RuntimeError(
            "No completed ensemble training run found in MLflow -- run training/train_ensemble.py first."
        )
    parent_run = runs[0]
    parent_run_id = parent_run.info.run_id
    logger.info(f"Loading ensemble components from MLflow run {parent_run_id}")

    component_names = ["logistic_regression", "random_forest", "gbt"]
    models = {}
    for name in component_names:
        # Each base model was logged as a NESTED run with run_name == name; find it
        # among the parent run's children rather than guessing artifact paths.
        child_runs = client.search_runs(
            experiment_ids=[experiment.experiment_id],
            filter_string=f"tags.mlflow.parentRunId = '{parent_run_id}' and tags.mlflow.runName = '{name}'",
            max_results=1,
        )
        if not child_runs:
            raise RuntimeError(
                f"Could not find nested run for component model '{name}' under parent {parent_run_id}"
            )
        child_run_id = child_runs[0].info.run_id
        model_uri = f"runs:/{child_run_id}/model_{name}"
        models[name] = mlflow.spark.load_model(model_uri)
        logger.info(f"Loaded component model '{name}' from {model_uri}")

    return models


def read_raw_logs_stream(spark: SparkSession) -> DataFrame:
    raw_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", RAW_LOGS_TOPIC)
        .option("startingOffsets", "latest")
        .load()
    )
    parsed = (
        raw_stream.select(F.col("value").cast("string").alias("json_value"))
        .select(F.from_json(F.col("json_value"), RAW_LOG_SCHEMA).alias("data"))
        .select("data.*")
    )
    return parse_raw_logs(parsed)


def score_batch_with_ensemble(batch_df: DataFrame, models: dict, spark: SparkSession) -> DataFrame:
    """Scores one micro-batch of windowed features with all three component models and
    combines them via soft voting -- mirrors training/train_ensemble.py's
    soft_vote_ensemble()/evaluate_ensemble() logic exactly, applied at inference time."""
    if batch_df.rdd.isEmpty():
        return batch_df

    featurized = assemble_feature_vector(batch_df)
    featurized = featurized.withColumn("row_id", F.monotonically_increasing_id())
    featurized.cache()

    get_pos_prob = F.udf(lambda v: float(v[1]), "double")

    scored_frames = []
    for name, model in models.items():
        preds = model.transform(featurized).select(
            "row_id", get_pos_prob(F.col("probability")).alias(f"pos_prob_{name}")
        )
        scored_frames.append(preds)

    combined = featurized
    for frame in scored_frames:
        combined = combined.join(frame, on="row_id")

    prob_cols = [f"pos_prob_{name}" for name in models.keys()]
    combined = combined.withColumn(
        "anomaly_score", sum(F.col(c) for c in prob_cols) / float(len(prob_cols))
    )
    combined = combined.withColumn("is_anomaly", F.col("anomaly_score") >= 0.5)

    return combined


def write_results_to_kafka(batch_df: DataFrame, epoch_id: int, models: dict, spark: SparkSession):
    """foreachBatch sink function: scores the batch and writes results to the
    anomaly-results Kafka topic as JSON."""
    scored = score_batch_with_ensemble(batch_df, models, spark)
    if scored is None or scored.rdd.isEmpty():
        return

    output = (
        scored.select(
            "window_start",
            "window_end",
            "service",
            "request_count",
            "error_rate",
            "avg_latency_ms",
            "p95_latency_ms",
            "rare_template_count",
            "anomaly_score",
            "is_anomaly",
        )
        .withColumn("window_start_str", F.col("window_start").cast(StringType()))
        .withColumn("window_end_str", F.col("window_end").cast(StringType()))
    )

    json_rows = output.select(
        F.to_json(
            F.struct(
                "window_start_str",
                "window_end_str",
                "service",
                "request_count",
                "error_rate",
                "avg_latency_ms",
                "p95_latency_ms",
                "rare_template_count",
                "anomaly_score",
                "is_anomaly",
            )
        ).alias("value"),
        F.col("service").alias("key"),
    )

    (
        json_rows.write.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("topic", ANOMALY_RESULTS_TOPIC)
        .save()
    )

    n_anomalies = output.filter(F.col("is_anomaly")).count()
    if n_anomalies > 0:
        logger.warning(
            f"[epoch {epoch_id}] {n_anomalies} anomalous window(s) detected and published"
        )
    else:
        logger.info(f"[epoch {epoch_id}] batch scored, no anomalies")


def main():
    spark = build_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    logger.info("Loading ensemble component models from MLflow...")
    models = load_ensemble_components()

    logger.info(
        f"Subscribing to '{RAW_LOGS_TOPIC}', will publish results to '{ANOMALY_RESULTS_TOPIC}'"
    )
    parsed_logs = read_raw_logs_stream(spark)
    windowed_features = compute_windowed_features(parsed_logs)

    query = (
        windowed_features.writeStream.outputMode("update")
        .foreachBatch(
            lambda batch_df, epoch_id: write_results_to_kafka(batch_df, epoch_id, models, spark)
        )
        .trigger(processingTime="10 seconds")
        .option("checkpointLocation", "/tmp/log-anomaly-checkpoints/infer")
        .start()
    )

    logger.info("Inference streaming query started. Awaiting termination (Ctrl+C to stop)...")
    query.awaitTermination()


if __name__ == "__main__":
    main()
