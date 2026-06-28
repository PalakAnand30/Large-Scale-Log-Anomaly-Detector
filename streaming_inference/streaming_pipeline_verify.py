"""
Phase 3 -- Spark Structured Streaming ingestion pipeline (local verification).

Reads raw log events from the Kafka `raw-logs` topic, parses the JSON payload against
the shared schema, and computes the same windowed features that Phase 2's batch path
computes -- using the shared feature_engineering.features module so there is exactly
one implementation of "what a feature window looks like," not two that can drift apart.

This script writes to the console sink for local verification. Phase 5 extends this
with model scoring and a Kafka sink instead of console output.

Run with:
    spark-submit \
        --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
        streaming_inference/streaming_pipeline.py --mode verify
"""
import logging
import os
import pathlib
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from feature_engineering.features import RAW_LOG_SCHEMA, parse_raw_logs, compute_windowed_features  # noqa: E402

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
logger = logging.getLogger("streaming_pipeline_verify")

KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
RAW_LOGS_TOPIC = os.environ.get("RAW_LOGS_TOPIC", "raw-logs")


def build_spark_session(app_name: str = "log-anomaly-streaming-verify") -> SparkSession:
    return (
        SparkSession.builder
        .appName(app_name)
        .config("spark.sql.shuffle.partitions", "6")  # matches raw-logs topic partition count
        .getOrCreate()
    )


def read_raw_logs_stream(spark: SparkSession):
    """Reads the raw-logs Kafka topic and parses the JSON value column into structured
    columns matching RAW_LOG_SCHEMA."""
    raw_stream = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", RAW_LOGS_TOPIC)
        .option("startingOffsets", "latest")
        .load()
    )

    parsed = (
        raw_stream
        .select(F.col("value").cast("string").alias("json_value"))
        .select(F.from_json(F.col("json_value"), RAW_LOG_SCHEMA).alias("data"))
        .select("data.*")
    )

    return parse_raw_logs(parsed)


def main():
    spark = build_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    logger.info(f"Subscribing to Kafka topic '{RAW_LOGS_TOPIC}' at {KAFKA_BOOTSTRAP_SERVERS}")
    parsed_logs = read_raw_logs_stream(spark)
    windowed_features = compute_windowed_features(parsed_logs)

    query = (
        windowed_features
        .select(
            "window_start", "window_end", "service", "request_count", "error_rate",
            "avg_latency_ms", "p95_latency_ms", "distinct_template_count",
            "rare_template_count", "rare_template_rate", "status_5xx_rate", "label",
        )
        .writeStream
        .outputMode("update")
        .format("console")
        .option("truncate", "false")
        .trigger(processingTime="10 seconds")
        .start()
    )

    logger.info("Streaming query started. Awaiting termination (Ctrl+C to stop)...")
    query.awaitTermination()


if __name__ == "__main__":
    main()
