"""Tiny real offline generation/train/evaluate/MLflow roundtrip; never headline evidence."""

import argparse
import hashlib
import json
import time
from pathlib import Path

import mlflow
import numpy as np
import pandas as pd
from sklearn.metrics import average_precision_score, f1_score

from feature_engineering.build_training_data import build_dataset
from feature_engineering.features import FEATURE_COLUMNS
from feature_engineering.spark import local_spark_session
from training.data import load_evaluation_data
from training.metrics import bootstrap_metrics
from training.splits import assert_time_separation, chronological_split
from training.train_ensemble import train_scenario


def run_smoke(output_dir):
    started = time.perf_counter()
    output_dir = output_dir.resolve()
    output_dir.mkdir(parents=True, exist_ok=True)
    spark = local_spark_session("log-anomaly-ci-smoke")
    spark.sparkContext.setLogLevel("WARN")
    try:
        manifest = build_dataset(
            n_events=3000,
            seed=42,
            anomaly_probability=0.003,
            output_dir=output_dir / "data",
            results_dir=output_dir,
            spark=spark,
        )
        frame, _, _ = load_evaluation_data(spark, output_dir / "data/manifest.json")
        splits = chronological_split(frame)
        assert_time_separation(splits["train"], splits["validation"], 30)
        assert_time_separation(splits["validation"], splits["test"], 30)
        mlflow.set_tracking_uri((output_dir / "mlruns").as_uri())
        mlflow.set_experiment("ci-smoke-not-headline")
        with mlflow.start_run(run_name="tiny-offline-train-evaluate") as parent:
            training = train_scenario(
                spark, splits, "label", "chronological_any", output_dir, smoke=True
            )
            prediction_path = Path(training["predictions_file"])
            assert (
                hashlib.sha256(prediction_path.read_bytes()).hexdigest()
                == training["predictions_sha256"]
            )
            predictions = pd.read_parquet(prediction_path)
            metrics = {}
            for name in training["models"]:
                scores = predictions[f"score_{name}"].to_numpy()
                flags = predictions[f"prediction_{name}"].to_numpy(dtype=bool)
                result = bootstrap_metrics(
                    predictions, scores, flags, "label", replicates=20, block_seconds=60
                )
                np.testing.assert_allclose(
                    result["point"]["f1"], f1_score(predictions.label, flags)
                )
                np.testing.assert_allclose(
                    result["point"]["pr_auc"], average_precision_score(predictions.label, scores)
                )
                metrics[name] = result
                mlflow.log_metric(f"smoke_test_{name}_f1", result["point"]["f1"])
            artifact = mlflow.pyfunc.load_model(training["models"]["ensemble"]["artifact_uri"])
            shuffled = splits["test"].sample(frac=1, random_state=7)
            actual = artifact.predict(shuffled[FEATURE_COLUMNS].astype(float))
            expected = predictions.set_index("row_key").reindex(shuffled.row_key)
            np.testing.assert_allclose(
                actual.anomaly_score, expected.score_ensemble, rtol=1e-10, atol=1e-10
            )
            np.testing.assert_array_equal(actual.is_anomaly, expected.prediction_ensemble)
            summary = {
                "smoke_only": True,
                "headline_result": False,
                "passed": True,
                "dataset_event_count": manifest["event_count"],
                "dataset_sha256": manifest["sha256"],
                "seed": manifest["seed"],
                "splits": training["splits"],
                "models": metrics,
                "mlflow_parent_run_id": parent.info.run_id,
                "ensemble_artifact_roundtrip_verified": True,
                "independent_sklearn_metrics_verified": True,
                "measured_seconds": time.perf_counter() - started,
                "source_sha256": {
                    str(path): hashlib.sha256(path.read_bytes()).hexdigest()
                    for path in [Path(__file__).resolve(), *sorted(Path("training").glob("*.py"))]
                },
            }
            path = output_dir / "summary.json"
            path.write_text(json.dumps(summary, indent=2, allow_nan=False) + "\n")
            mlflow.log_artifact(str(path))
            print(
                f"CI smoke passed in {summary['measured_seconds']:.3f}s; never a headline result."
            )
            return summary
    finally:
        spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, default=Path("results/smoke/ci"))
    run_smoke(parser.parse_args().output_dir)
