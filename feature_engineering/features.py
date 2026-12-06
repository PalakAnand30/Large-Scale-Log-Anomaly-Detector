"""
Phase 2 -- Shared feature engineering.

This module defines the feature schema and aggregation logic used by BOTH:
  - Phase 2/4's batch training pipeline (reads historical Parquet logs)
  - Phase 3/5's streaming inference pipeline (reads live Kafka logs)

Keeping this logic in one shared module is deliberate: if batch-training features and
streaming-inference features were implemented twice, they would eventually drift apart
silently, and the model would be scored against features it wasn't trained on. This
"training/serving skew" bug is one of the most common real-world ML pipeline failures.

Both Spark batch and Spark Structured Streaming DataFrames support the same
`.groupBy(window(...)).agg(...)` API, so the same function works for both.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

# ---- Raw log schema (matches the JSON produced by ingestion/log_producer.py) ----
RAW_LOG_SCHEMA = StructType(
    [
        StructField("event_id", LongType(), nullable=True),
        StructField("anomaly_type", StringType(), nullable=True),
        StructField("burst_id", LongType(), nullable=True),
        StructField("timestamp", StringType(), nullable=False),
        StructField("service", StringType(), nullable=False),
        StructField("level", StringType(), nullable=False),
        StructField("status_code", IntegerType(), nullable=False),
        StructField("latency_ms", IntegerType(), nullable=False),
        StructField("message", StringType(), nullable=False),
        StructField("template_id", IntegerType(), nullable=False),
        StructField(
            "ground_truth_anomalous", BooleanType(), nullable=True
        ),  # only present in synthetic/training data
    ]
)

# Known "normal" template id range -- anything outside this range at inference time counts
# toward the "rare/unseen template" feature. Mirrors ingestion/log_producer.py's ranges:
# 0-99 = normal templates, 100-199 = error templates, 200+ = rare templates.
KNOWN_NORMAL_TEMPLATE_MAX_ID = 99

WINDOW_DURATION = "30 seconds"
SLIDE_DURATION = "10 seconds"

FEATURE_COLUMNS = [
    "request_count",
    "error_rate",
    "avg_latency_ms",
    "p95_latency_ms",
    "distinct_template_count",
    "rare_template_count",
    "rare_template_rate",
]


def parse_raw_logs(df: DataFrame, timestamp_col: str = "timestamp") -> DataFrame:
    """Casts the raw string timestamp to a proper TimestampType column.
    Expects df to already have RAW_LOG_SCHEMA columns (after from_json parsing)."""
    return df.withColumn("event_time", F.to_timestamp(F.col(timestamp_col)))


def compute_windowed_features(
    df: DataFrame,
    watermark: str = "1 minute",
    *,
    group_columns: tuple[str, ...] = ("service",),
    include_event_metadata: bool = False,
) -> DataFrame:
    """Aggregates parsed log events into windowed feature rows.

    Works identically for a batch DataFrame (training, Phase 4) and a streaming
    DataFrame (inference, Phase 5) -- Spark's windowed aggregation API is the same
    for both, which is exactly why this function is shared rather than duplicated.

    For streaming DataFrames, a watermark is required to bound late-data state; for
    batch DataFrames, withWatermark is a harmless no-op.
    """
    metadata = (
        [
            F.min("event_time").alias("first_event_time"),
            F.max("event_time").alias("last_event_time"),
        ]
        if include_event_metadata
        else []
    )
    # collect_set is exact and supported in streaming, unlike countDistinct.
    # State is bounded by the watermark and the synthetic generator template vocabulary.
    windowed = (
        df.withWatermark("event_time", watermark)
        .groupBy(
            F.window(F.col("event_time"), WINDOW_DURATION, SLIDE_DURATION),
            *[F.col(column) for column in group_columns],
        )
        .agg(
            F.count("*").alias("request_count"),
            F.avg(F.when(F.col("status_code") >= 500, 1).otherwise(0)).alias("error_rate"),
            F.avg("latency_ms").alias("avg_latency_ms"),
            F.expr("percentile_approx(latency_ms, 0.95)").alias("p95_latency_ms"),
            F.size(F.collect_set("template_id")).alias("distinct_template_count"),
            F.sum(
                F.when(F.col("template_id") > KNOWN_NORMAL_TEMPLATE_MAX_ID + 100, 1).otherwise(0)
            ).alias("rare_template_count"),
            F.sum(F.coalesce(F.col("ground_truth_anomalous"), F.lit(False)).cast("int")).alias(
                "anomalous_event_count"
            ),
            # Ground truth is only meaningful for synthetic/offline data; null in real production streams.
            F.max(F.coalesce(F.col("ground_truth_anomalous"), F.lit(False)).cast("int")).alias(
                "label"
            ),
            *metadata,
        )
        .withColumn("rare_template_rate", F.col("rare_template_count") / F.col("request_count"))
        .withColumn("anomaly_fraction", F.col("anomalous_event_count") / F.col("request_count"))
        .withColumn("label_majority", (F.col("anomaly_fraction") >= 0.5).cast("int"))
        .withColumn("window_start", F.col("window.start"))
        .withColumn("window_end", F.col("window.end"))
        .drop("window")
    )
    return windowed


def assemble_feature_vector(df: DataFrame):
    """Returns a Spark MLlib VectorAssembler-transformed DataFrame ready for model
    training or inference. Imported lazily to keep this module importable without
    a full Spark MLlib environment in lightweight contexts (e.g. unit-testing the
    pure aggregation logic)."""
    from pyspark.ml.feature import VectorAssembler

    assembler = VectorAssembler(
        inputCols=FEATURE_COLUMNS,
        outputCol="features",
        handleInvalid="skip",
    )
    return assembler.transform(df)
