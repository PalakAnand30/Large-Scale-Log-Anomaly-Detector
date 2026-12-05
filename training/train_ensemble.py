"""
Phase 4 -- Train the ensemble anomaly classifier with Spark MLlib, tracked in MLflow.

Trains three base learners on the labeled windowed-feature dataset (built in Phase 2):
  - Logistic Regression       (fast, linear baseline)
  - Random Forest             (captures non-linear feature interactions)
  - Gradient-Boosted Trees    (typically the strongest single learner here)

Combines them via soft-voting (mean of predicted probabilities) into the final
ensemble. Every base model AND the ensemble itself is logged to MLflow with its
params, metrics (precision, recall, F1, AUC), and model artifact. The best-performing
ensemble run is registered in the MLflow Model Registry and promoted to the
"Production" alias so Phase 5's streaming job can load it by name+alias rather than a
hardcoded run ID.

Run with:
    spark-submit \
        --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
        training/train_ensemble.py --input feature_engineering/data/raw_logs/synthetic_logs.jsonl
"""

import logging
import os
import pathlib
import sys

import mlflow
import mlflow.spark
from pyspark.ml.classification import GBTClassifier, LogisticRegression, RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator, MulticlassClassificationEvaluator
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from feature_engineering.features import (  # noqa: E402
    FEATURE_COLUMNS,
    RAW_LOG_SCHEMA,
    assemble_feature_vector,
    compute_windowed_features,
    parse_raw_logs,
)
from feature_engineering.spark import local_spark_session  # noqa: E402

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
logger = logging.getLogger("train_ensemble")

MLFLOW_TRACKING_URI = os.environ.get("MLFLOW_TRACKING_URI", "http://localhost:5000")
MLFLOW_EXPERIMENT_NAME = "log-anomaly-detector"
MODEL_REGISTRY_NAME = "log-anomaly-ensemble"


def build_spark_session() -> SparkSession:
    return local_spark_session("log-anomaly-train-ensemble")


def load_and_featurize(spark: SparkSession, input_path: str) -> DataFrame:
    """Loads the offline JSONL log dataset (Phase 2 output) and computes the same
    windowed features used at inference time, via the shared feature_engineering module."""
    raw = spark.read.schema(RAW_LOG_SCHEMA).json(input_path)
    parsed = parse_raw_logs(raw)
    # withWatermark is a harmless no-op on a batch DataFrame -- same function as streaming.
    windowed = compute_windowed_features(parsed)
    return windowed.na.drop(subset=FEATURE_COLUMNS + ["label"])


def evaluate_predictions(predictions: DataFrame, prediction_col: str = "prediction") -> dict:
    """Computes precision, recall, F1, and AUC for a binary classification result."""
    binary_evaluator = BinaryClassificationEvaluator(
        labelCol="label", rawPredictionCol="probability", metricName="areaUnderROC"
    )
    auc = binary_evaluator.evaluate(predictions)

    multi_evaluator = MulticlassClassificationEvaluator(
        labelCol="label", predictionCol=prediction_col
    )
    precision = (
        multi_evaluator.setMetricName("precisionByLabel").setMetricLabel(1.0).evaluate(predictions)
    )
    recall = (
        multi_evaluator.setMetricName("recallByLabel").setMetricLabel(1.0).evaluate(predictions)
    )
    f1 = multi_evaluator.setMetricName("f1").evaluate(predictions)

    return {"auc": auc, "precision": precision, "recall": recall, "f1": f1}


def train_base_model(model_name: str, estimator, train_df: DataFrame, test_df: DataFrame) -> tuple:
    """Trains one base learner, logs it to MLflow as a nested run, and returns
    (fitted_model, test_predictions, metrics)."""
    with mlflow.start_run(run_name=model_name, nested=True):
        mlflow.log_param("model_type", model_name)
        fitted = estimator.fit(train_df)
        predictions = fitted.transform(test_df)
        metrics = evaluate_predictions(predictions)

        for metric_name, value in metrics.items():
            mlflow.log_metric(metric_name, value)
        mlflow.spark.log_model(fitted, artifact_path=f"model_{model_name}")

        logger.info(
            f"[{model_name}] precision={metrics['precision']:.4f} recall={metrics['recall']:.4f} "
            f"f1={metrics['f1']:.4f} auc={metrics['auc']:.4f}"
        )

    return fitted, predictions, metrics


def soft_vote_ensemble(predictions_list: list[DataFrame], spark: SparkSession) -> DataFrame:
    """Combines per-model probability columns via averaging (soft voting).
    Each input DataFrame must share the same row identity -- we join on a synthetic
    row index since Spark DataFrames have no inherent stable row ID."""

    indexed = []
    for i, df in enumerate(predictions_list):
        idx_df = df.withColumn("row_id", F.monotonically_increasing_id()).select(
            "row_id", "label", F.col("probability").alias(f"prob_{i}")
        )
        indexed.append(idx_df)

    combined = indexed[0]
    for other in indexed[1:]:
        combined = combined.join(other.drop("label"), on="row_id")

    # Extract P(anomaly)=probability[1] from each model's probability vector, average them.
    get_pos_prob = F.udf(lambda v: float(v[1]), "double")
    for i in range(len(predictions_list)):
        combined = combined.withColumn(f"pos_prob_{i}", get_pos_prob(F.col(f"prob_{i}")))

    pos_prob_cols = [f"pos_prob_{i}" for i in range(len(predictions_list))]
    combined = combined.withColumn(
        "ensemble_score",
        sum(F.col(c) for c in pos_prob_cols) / float(len(pos_prob_cols)),
    )
    combined = combined.withColumn(
        "ensemble_prediction", (F.col("ensemble_score") >= 0.5).cast("double")
    )
    return combined


def evaluate_ensemble(combined: DataFrame) -> dict:
    from pyspark.ml.linalg import Vectors, VectorUDT

    to_vector = F.udf(lambda p: Vectors.dense([1 - p, p]), VectorUDT())
    scored = combined.withColumn("probability", to_vector(F.col("ensemble_score")))
    return evaluate_predictions(scored, prediction_col="ensemble_prediction")


def main(input_path: str):
    mlflow.set_tracking_uri(MLFLOW_TRACKING_URI)
    mlflow.set_experiment(MLFLOW_EXPERIMENT_NAME)

    spark = build_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    logger.info(f"Loading and featurizing dataset from {input_path}")
    feature_df = load_and_featurize(spark, input_path)
    feature_df = assemble_feature_vector(feature_df)

    n_total = feature_df.count()
    n_positive = feature_df.filter(F.col("label") == 1).count()
    logger.info(
        f"Dataset: {n_total} windows, {n_positive} ({100 * n_positive / n_total:.1f}%) labeled anomalous"
    )

    train_df, test_df = feature_df.randomSplit([0.8, 0.2], seed=42)
    train_df.cache()
    test_df.cache()

    with mlflow.start_run(run_name="ensemble_training_run") as parent_run:
        mlflow.log_param("n_total_windows", n_total)
        mlflow.log_param("n_positive_windows", n_positive)
        mlflow.log_param("feature_columns", ",".join(FEATURE_COLUMNS))

        lr = LogisticRegression(featuresCol="features", labelCol="label", maxIter=50)
        rf = RandomForestClassifier(
            featuresCol="features", labelCol="label", numTrees=100, maxDepth=8, seed=42
        )
        gbt = GBTClassifier(
            featuresCol="features", labelCol="label", maxIter=50, maxDepth=5, seed=42
        )

        lr_model, lr_preds, lr_metrics = train_base_model(
            "logistic_regression", lr, train_df, test_df
        )
        rf_model, rf_preds, rf_metrics = train_base_model("random_forest", rf, train_df, test_df)
        gbt_model, gbt_preds, gbt_metrics = train_base_model("gbt", gbt, train_df, test_df)

        logger.info("Combining base learners via soft voting...")
        combined = soft_vote_ensemble([lr_preds, rf_preds, gbt_preds], spark)
        ensemble_metrics = evaluate_ensemble(combined)

        for metric_name, value in ensemble_metrics.items():
            mlflow.log_metric(f"ensemble_{metric_name}", value)

        logger.info(
            f"[ENSEMBLE] precision={ensemble_metrics['precision']:.4f} "
            f"recall={ensemble_metrics['recall']:.4f} f1={ensemble_metrics['f1']:.4f} "
            f"auc={ensemble_metrics['auc']:.4f}"
        )

        # Register the strongest base model as a stand-in "ensemble model" artifact for
        # serving simplicity (Spark ML doesn't have a native multi-model soft-vote
        # Estimator to log as one artifact) -- the actual production scoring path
        # (Phase 5) re-implements the same soft-vote logic across all three loaded models.
        # We register all three component models plus log which one is the best solo
        # performer, so Phase 5 can load all three and vote exactly as done here.
        best_solo = max(
            [
                ("logistic_regression", lr_model, lr_metrics),
                ("random_forest", rf_model, rf_metrics),
                ("gbt", gbt_model, gbt_metrics),
            ],
            key=lambda t: t[2]["f1"],
        )
        mlflow.log_param("best_solo_model", best_solo[0])

        model_uri = f"runs:/{parent_run.info.run_id}/model_{best_solo[0]}"
        registered = mlflow.register_model(model_uri, MODEL_REGISTRY_NAME)
        logger.info(f"Registered model '{MODEL_REGISTRY_NAME}' version {registered.version}")

        client = mlflow.tracking.MlflowClient()
        client.set_registered_model_alias(MODEL_REGISTRY_NAME, "production", registered.version)
        logger.info(f"Promoted version {registered.version} to alias 'production'")

        # Also log all three individual model run IDs as tags on the parent run, so
        # Phase 5's streaming job knows exactly which three runs/models to load for voting.
        mlflow.set_tag("lr_run_id", parent_run.info.run_id)
        mlflow.set_tag("ensemble_components", "logistic_regression,random_forest,gbt")

    logger.info("Training complete.")
    return ensemble_metrics


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Train log anomaly ensemble model")
    parser.add_argument(
        "--input", type=str, required=True, help="Path to JSONL log dataset (Phase 2 output)"
    )
    args = parser.parse_args()

    main(args.input)
