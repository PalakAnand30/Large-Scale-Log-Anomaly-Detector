"""Phase B: fit on purged chronological splits and tune using validation only.

`make train` includes both label definitions, each held-out type, and matched
80/20 chronological vs legacy Spark randomSplit diagnostics. Everything is local.
"""

import argparse
import hashlib
import json
import logging
import time
from pathlib import Path

import mlflow
import mlflow.sklearn
import mlflow.spark
import numpy as np
import pandas as pd
from pyspark.ml.classification import GBTClassifier, LogisticRegression, RandomForestClassifier

from feature_engineering.features import FEATURE_COLUMNS
from feature_engineering.spark import SPARK_CONFIG, local_spark_session
from training.baselines import fit_baselines
from training.data import ANOMALY_TYPES, load_evaluation_data
from training.ensemble import collect_scores, log_voting_model, spark_input
from training.metrics import choose_threshold, point_metrics
from training.splits import (
    chronological_split,
    exclude_type,
    split_summary,
    temporal_overlap_summary,
)

LOGGER = logging.getLogger(__name__)
SUPERVISED = ("logistic_regression", "random_forest", "gbt", "ensemble")
BASELINES = (
    "rule_error_rate",
    "rule_p95_latency_ms",
    "rule_rare_template_rate",
    "rule_or",
    "rolling_zscore",
    "isolation_forest",
)


def dump_json(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, indent=2, allow_nan=False) + "\n")


def estimators(smoke=False):
    return {
        "logistic_regression": LogisticRegression(maxIter=10 if smoke else 40, regParam=0.01),
        "random_forest": RandomForestClassifier(
            numTrees=5 if smoke else 50, maxDepth=3 if smoke else 6, seed=42
        ),
        "gbt": GBTClassifier(maxIter=3 if smoke else 30, maxDepth=2 if smoke else 3, seed=42),
    }


def save_predictions(frame, scores, outputs, destination):
    columns = [
        "row_key",
        "service",
        "window_start",
        "window_end",
        "label",
        "label_majority",
        "burst_ids",
        *[f"type_{kind}" for kind in ANOMALY_TYPES],
    ]
    prediction_frame = frame[columns].copy()
    for name, values in scores.items():
        prediction_frame[f"score_{name}"] = values
        threshold = outputs[name]["threshold"]
        prediction_frame[f"prediction_{name}"] = (
            values > threshold if outputs[name]["operator"] == ">" else values >= threshold
        )
    destination.parent.mkdir(parents=True, exist_ok=True)
    prediction_frame.to_parquet(destination, index=False)
    return hashlib.sha256(destination.read_bytes()).hexdigest()


def train_scenario(
    spark, splits, label_col, scenario, output_dir, *, smoke=False, diagnostic=False
):
    started = time.perf_counter()
    train = splits["train"]
    validation = splits.get("validation")
    test = splits["test"]
    if train[label_col].nunique() != 2 or (not diagnostic and validation[label_col].nunique() != 2):
        raise ValueError(f"{scenario}: both training and validation classes are required")
    with mlflow.start_run(run_name=scenario, nested=True) as scenario_run:
        mlflow.log_params(
            {
                "scenario": scenario,
                "label_column": label_col,
                "diagnostic_fixed_threshold": diagnostic,
            }
        )
        mlflow.log_dict(split_summary(splits), "split_summary.json")
        data = spark_input(spark, train, label_col).cache()
        data.count()
        scoring_frame = test if diagnostic else pd.concat([validation, test])
        scoring = spark_input(spark, scoring_frame, label_col).cache()
        scoring.count()
        models, model_meta, component_uris = {}, {}, {}
        try:
            for name, estimator in estimators(smoke).items():
                LOGGER.info("%s: fitting %s on %s windows", scenario, name, len(train))
                with mlflow.start_run(run_name=name, nested=True) as run:
                    params = {
                        param.name: value for param, value in estimator.extractParamMap().items()
                    }
                    mlflow.log_params(params)
                    fitted = estimator.fit(data)
                    info = mlflow.spark.log_model(
                        fitted,
                        artifact_path="model",
                        pip_requirements=["pyspark==3.5.1", "mlflow==2.14.1", "setuptools==75.6.0"],
                    )
                    models[name] = fitted
                    component_uris[name] = info.model_uri
                    model_meta[name] = {
                        "run_id": run.info.run_id,
                        "artifact_uri": info.model_uri,
                        "params": params,
                    }
            combined_scores = collect_scores(models, scoring, scoring_frame.row_key)
        finally:
            data.unpersist()
            scoring.unpersist()
        n_validation = 0 if diagnostic else len(validation)
        outputs = {}
        for name, values in combined_scores.items():
            threshold = (
                0.5
                if diagnostic
                else choose_threshold(validation[label_col], values[:n_validation])
            )
            outputs[name] = {
                "threshold": threshold,
                "operator": ">=",
                "params": model_meta.get(name, {}).get("params", {}),
                "validation_scores": values[:n_validation],
                "test_scores": values[n_validation:],
            }
        if not diagnostic:
            outputs.update(fit_baselines(splits, label_col))
        for name, item in outputs.items():
            if name not in model_meta:
                with mlflow.start_run(run_name=name, nested=True) as run:
                    artifact_uri = None
                    if "model" in item:
                        info = mlflow.sklearn.log_model(
                            item["model"], "model", pip_requirements=["scikit-learn==1.9.1"]
                        )
                        artifact_uri = info.model_uri
                    elif name == "ensemble":
                        info = log_voting_model(component_uris, item["threshold"])
                        artifact_uri = info.model_uri
                    else:
                        mlflow.log_dict(
                            {"components": component_uris}
                            if name == "ensemble"
                            else item["params"],
                            "model_specification.json",
                        )
                    model_meta[name] = {
                        "run_id": run.info.run_id,
                        "artifact_uri": artifact_uri,
                        "params": item["params"],
                    }
            metadata = model_meta[name]
            metadata.update(threshold=item["threshold"], operator=item["operator"])
            if not diagnostic:
                val_scores = item["validation_scores"]
                val_predictions = (
                    val_scores > item["threshold"]
                    if item["operator"] == ">"
                    else val_scores >= item["threshold"]
                )
                metadata["validation_metrics"] = point_metrics(
                    validation[label_col], val_scores, val_predictions
                )
            with mlflow.start_run(run_id=metadata["run_id"], nested=True):
                mlflow.log_param("decision_threshold", item["threshold"])
                mlflow.log_param("threshold_operator", item["operator"])
                mlflow.log_dict(item["params"], "configuration.json")
                mlflow.set_tags({"phase": "B", "scenario": scenario, "label_column": label_col})
                if not diagnostic:
                    mlflow.log_metrics(
                        {
                            f"validation_{key}": value
                            for key, value in metadata["validation_metrics"].items()
                            if value is not None
                        }
                    )
        prediction_file = output_dir / "predictions" / f"{scenario}.parquet"
        sha256 = save_predictions(
            test,
            {name: item["test_scores"] for name, item in outputs.items()},
            outputs,
            prediction_file,
        )
        mlflow.log_artifact(str(prediction_file), "predictions")
        if not diagnostic:
            val_file = output_dir / "predictions" / f"{scenario}_validation.parquet"
            save_predictions(
                validation,
                {name: item["validation_scores"] for name, item in outputs.items()},
                outputs,
                val_file,
            )
            mlflow.log_artifact(str(val_file), "predictions")
        LOGGER.info("%s: completed in %.2fs", scenario, time.perf_counter() - started)
        return {
            "scenario_run_id": scenario_run.info.run_id,
            "label_col": label_col,
            "diagnostic": diagnostic,
            "splits": split_summary(splits),
            "train_test_temporal_overlap": temporal_overlap_summary(
                splits["train"], splits["test"]
            ),
            "models": model_meta,
            "predictions_file": str(prediction_file),
            "predictions_sha256": sha256,
            "fit_and_score_seconds": time.perf_counter() - started,
        }


def register_validated_candidate(primary, tracking_uri):
    models = primary["models"]
    best_baseline = max(BASELINES, key=lambda name: models[name]["validation_metrics"]["f1"])
    best_model = max(SUPERVISED, key=lambda name: models[name]["validation_metrics"]["f1"])
    baseline_f1 = models[best_baseline]["validation_metrics"]["f1"]
    beats = models[best_model]["validation_metrics"]["f1"] > baseline_f1
    candidate = best_model if beats else "ensemble"
    model_uri = models["ensemble"]["artifact_uri"]
    if candidate != "ensemble":
        with mlflow.start_run(run_id=models[candidate]["run_id"], nested=True):
            model_uri = log_voting_model(
                {candidate: models[candidate]["artifact_uri"]},
                models[candidate]["threshold"],
                artifact_path="selected_model",
            ).model_uri
    registry_name = "log-anomaly-selected" if beats else "log-anomaly-ensemble"
    alias = "validated" if beats else "ensemble"
    version = mlflow.register_model(model_uri, registry_name)
    client = mlflow.tracking.MlflowClient()
    client.set_registered_model_alias(registry_name, alias, version.version)
    client.set_model_version_tag(
        registry_name, version.version, "beats_best_baseline_on_validation", str(beats)
    )
    comparison = {
        "best_baseline": best_baseline,
        "baseline_validation_f1": baseline_f1,
        "best_ml_model": best_model,
        "best_ml_validation_f1": models[best_model]["validation_metrics"]["f1"],
        "ensemble_validation_f1": models["ensemble"]["validation_metrics"]["f1"],
        "beats_best_baseline": beats,
        "registered_model": candidate,
        "registry_name": registry_name,
        "registry_version": str(version.version),
        "alias": alias,
        "artifact_uri": model_uri,
        "tracking_uri": tracking_uri,
        "policy": "strict validation F1 improvement; otherwise register ensemble as a documented fallback",
    }
    # Verify registry lookup resolves to the real artifact, with expected threshold and scores.
    sample = pd.read_parquet(primary["predictions_file"]).head(32)
    comparison["roundtrip_sample_row_keys"] = sample.row_key.tolist()
    return comparison


def run_training(
    manifest_path=Path("data/manifest.json"),
    output_dir=Path("results"),
    tracking_dir=Path("mlruns"),
    *,
    smoke=False,
    resume=False,
):
    started = time.perf_counter()
    tracking_uri = tracking_dir.resolve().as_uri()
    mlflow.set_tracking_uri(tracking_uri)
    mlflow.set_experiment("log-anomaly-detector-phase-b")
    spark = local_spark_session("log-anomaly-phase-b")
    spark.sparkContext.setLogLevel("WARN")
    try:
        frame, bursts, manifest = load_evaluation_data(spark, manifest_path)
        output_dir.mkdir(parents=True, exist_ok=True)
        (output_dir / "predictions").mkdir(parents=True, exist_ok=True)
        bursts.to_parquet(output_dir / "predictions" / "bursts.parquet", index=False)
        chronological = chronological_split(frame)
        scenarios = {}
        for label_name, label_col in (("any", "label"), ("majority", "label_majority")):
            scenarios[f"chronological_{label_name}"] = (chronological, label_col, False)
            for kind in ANOMALY_TYPES:
                scenarios[f"held_out_{kind}_{label_name}"] = (
                    exclude_type(chronological, kind),
                    label_col,
                    False,
                )
        # Matched 80/20 controls distinguish split leakage from a different train size or tuning.
        cut = pd.Timestamp(
            np.sort(frame.window_start.unique())[int(frame.window_start.nunique() * 0.8)]
        )
        scenarios["leakage_chronological_80"] = (
            {
                "train": frame.loc[frame.window_end <= cut].copy(),
                "test": frame.loc[frame.window_start >= cut + pd.Timedelta(seconds=30)].copy(),
            },
            "label",
            True,
        )
        legacy_frame = spark_input(spark, frame).select("row_key")
        old_train, old_test = legacy_frame.randomSplit([0.8, 0.2], seed=42)
        train_keys = {row.row_key for row in old_train.collect()}
        test_keys = {row.row_key for row in old_test.collect()}
        scenarios["leakage_random_80"] = (
            {
                "train": frame.loc[frame.row_key.isin(train_keys)].copy(),
                "test": frame.loc[frame.row_key.isin(test_keys)].copy(),
            },
            "label",
            True,
        )
        path = output_dir / "training_runs.json"
        evidence = (
            json.loads(path.read_text())
            if resume and path.exists()
            else {
                "schema_version": 1,
                "complete": False,
                "dataset": manifest,
                "scenarios": {},
                "smoke": smoke,
                "tracking_uri": tracking_uri,
                "spark_config": SPARK_CONFIG,
            }
        )
        if evidence["dataset"]["sha256"] != manifest["sha256"] or evidence["smoke"] != smoke:
            raise ValueError("resume settings do not match saved run")
        with mlflow.start_run(
            run_id=evidence.get("parent_run_id"), run_name="phase_b_offline_evaluation"
        ) as parent:
            evidence["parent_run_id"] = parent.info.run_id
            mlflow.log_params(
                {
                    "dataset_sha256": manifest["sha256"],
                    "feature_columns": ",".join(FEATURE_COLUMNS),
                    "seed": 42,
                    "gap_seconds": 30,
                    "smoke": smoke,
                }
            )
            for name, (splits, label_col, diagnostic) in scenarios.items():
                if name not in evidence["scenarios"]:
                    evidence["scenarios"][name] = train_scenario(
                        spark,
                        splits,
                        label_col,
                        name,
                        output_dir,
                        smoke=smoke,
                        diagnostic=diagnostic,
                    )
                    dump_json(path, evidence)
                    spark.sparkContext._jvm.java.lang.System.gc()
            evidence["selection"] = register_validated_candidate(
                evidence["scenarios"]["chronological_any"], tracking_uri
            )
            # Load the registered artifact and compare its actual output with saved scores.
            registered = evidence["selection"]
            selected = registered["registered_model"]
            loaded = mlflow.pyfunc.load_model(
                f"models:/{registered['registry_name']}@{registered['alias']}"
            )
            primary_test = scenarios["chronological_any"][0]["test"].head(32)
            actual = loaded.predict(primary_test[FEATURE_COLUMNS].astype(float))
            saved = pd.read_parquet(
                evidence["scenarios"]["chronological_any"]["predictions_file"]
            ).head(32)
            np.testing.assert_allclose(
                actual.anomaly_score, saved[f"score_{selected}"], rtol=1e-10, atol=1e-10
            )
            np.testing.assert_array_equal(actual.is_anomaly, saved[f"prediction_{selected}"])
            registered["registry_prediction_roundtrip_verified"] = True
            evidence["complete"] = True
            evidence["measured_training_seconds"] = time.perf_counter() - started
            evidence["source_sha256"] = {
                str(p): hashlib.sha256(p.read_bytes()).hexdigest()
                for p in sorted(Path("training").glob("*.py"))
            }
            evidence["dependency_lock_sha256"] = hashlib.sha256(
                Path("uv.lock").read_bytes()
            ).hexdigest()
            dump_json(path, evidence)
            mlflow.log_dict(registered, "validation_selection.json")
        return evidence
    finally:
        spark.stop()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", type=Path, default=Path("data/manifest.json"))
    parser.add_argument("--output-dir", type=Path, default=Path("results"))
    parser.add_argument("--tracking-dir", type=Path, default=Path("mlruns"))
    parser.add_argument(
        "--smoke", action="store_true", help="Tiny model sizes; never a headline result"
    )
    parser.add_argument(
        "--resume", action="store_true", help="Resume completed scenarios for identical settings"
    )
    args = parser.parse_args()
    run_training(
        args.manifest, args.output_dir, args.tracking_dir, smoke=args.smoke, resume=args.resume
    )


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
    main()
