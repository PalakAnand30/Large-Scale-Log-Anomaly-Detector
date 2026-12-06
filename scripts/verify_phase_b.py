"""Independently verify saved Phase B metrics, decisions, provenance and MLflow records."""

import hashlib
import json
import xml.etree.ElementTree as ET
from pathlib import Path

import mlflow
import numpy as np
import pandas as pd
from sklearn.metrics import (
    average_precision_score,
    f1_score,
    precision_score,
    recall_score,
    roc_auc_score,
)

from training.data import ANOMALY_TYPES, per_type_mask
from training.train_ensemble import BASELINES, SUPERVISED


def main():
    root = Path("results")
    training = json.loads((root / "training_runs.json").read_text())
    metrics = json.loads((root / "offline_metrics.json").read_text())
    assert training["complete"] and not training["smoke"] and not metrics["smoke"]
    assert len(training["scenarios"]) == len(metrics["scenarios"]) == 10
    for source, expected in training["source_sha256"].items():
        assert hashlib.sha256(Path(source).read_bytes()).hexdigest() == expected, source
    fit_lock = Path("results/phase_b_environment.lock")
    if not fit_lock.exists():
        fit_lock = Path("uv.lock")
    assert hashlib.sha256(fit_lock.read_bytes()).hexdigest() == training["dependency_lock_sha256"]
    mlflow.set_tracking_uri(training["tracking_uri"])
    client = mlflow.tracking.MlflowClient()
    checks = 0
    per_type_checks = 0
    for scenario, info in training["scenarios"].items():
        path = Path(info["predictions_file"])
        assert hashlib.sha256(path.read_bytes()).hexdigest() == info["predictions_sha256"]
        frame = pd.read_parquet(path)
        assert frame.row_key.is_unique
        assert len(frame) == info["splits"]["test"]["rows"]
        if not info["diagnostic"]:
            bounds = info["splits"]
            for left, right in (("train", "validation"), ("validation", "test")):
                gap = (
                    pd.Timestamp(bounds[right]["window_start_min"])
                    - pd.Timestamp(bounds[left]["window_end_max"])
                ).total_seconds()
                assert gap >= 30
            assert info["train_test_temporal_overlap"]["test_windows_overlapping_train"] == 0
        for name, model in info["models"].items():
            predictions = frame[f"prediction_{name}"].to_numpy(dtype=bool)
            scores = frame[f"score_{name}"].to_numpy()
            expected_flags = (
                scores > model["threshold"]
                if model["operator"] == ">"
                else scores >= model["threshold"]
            )
            np.testing.assert_array_equal(predictions, expected_flags)
            reports = {
                "all": (
                    np.ones(len(frame), dtype=bool),
                    metrics["scenarios"][scenario]["models"][name]["test"],
                )
            }
            if not info["diagnostic"]:
                for kind in ANOMALY_TYPES:
                    reports[kind] = (
                        per_type_mask(frame, kind).to_numpy(),
                        metrics["scenarios"][scenario]["models"][name]["per_anomaly_type"][kind],
                    )
            for kind, (mask, report) in reports.items():
                y, p, s = frame.loc[mask, info["label_col"]], predictions[mask], scores[mask]
                reference = {
                    "precision": precision_score(y, p, zero_division=0),
                    "recall": recall_score(y, p, zero_division=0),
                    "f1": f1_score(y, p, zero_division=0),
                    "pr_auc": average_precision_score(y, s) if y.sum() else None,
                    "roc_auc": roc_auc_score(y, s) if y.nunique() == 2 else None,
                }
                for metric, value in reference.items():
                    actual = report["point"][metric]
                    assert (
                        actual is None
                        if value is None
                        else np.isclose(actual, value, atol=1e-12, rtol=1e-12)
                    )
                    interval = report["ci95"][metric]
                    if interval["low"] is not None:
                        assert 0 <= interval["low"] <= interval["high"] <= 1
                    assert interval["valid_replicates"] <= metrics["bootstrap"]["replicates"]
                checks += kind == "all"
                per_type_checks += kind != "all"
            run = client.get_run(model["run_id"])
            assert run.info.status == "FINISHED"
            assert np.isclose(run.data.metrics["test_f1"], reports["all"][1]["point"]["f1"])
            assert np.isclose(float(run.data.params["decision_threshold"]), model["threshold"])
            if model["artifact_uri"]:
                # Verify each fitted model/voting artifact contains a real MLmodel specification.
                mlflow.artifacts.download_artifacts(artifact_uri=model["artifact_uri"] + "/MLmodel")
    primary = training["scenarios"]["chronological_any"]["models"]
    selected = training["selection"]
    assert selected["best_baseline"] == max(
        BASELINES, key=lambda name: primary[name]["validation_metrics"]["f1"]
    )
    assert selected["best_ml_model"] == max(
        SUPERVISED, key=lambda name: primary[name]["validation_metrics"]["f1"]
    )
    assert selected["beats_best_baseline"] == (
        selected["best_ml_validation_f1"] > selected["baseline_validation_f1"]
    )
    assert selected["registry_prediction_roundtrip_verified"]
    registered = client.get_model_version_by_alias(selected["registry_name"], selected["alias"])
    assert str(registered.version) == selected["registry_version"]
    suite = ET.parse(root / "phase_b_tests.xml").getroot().find("testsuite")
    tests = {key: int(suite.attrib[key]) for key in ("tests", "failures", "errors", "skipped")}
    assert tests["failures"] == tests["errors"] == tests["skipped"] == 0
    output = {
        "scenarios_verified": len(training["scenarios"]),
        "overall_detector_metric_sets_verified_against_sklearn": checks,
        "per_type_metric_sets_verified_against_sklearn": per_type_checks,
        "prediction_hashes_flags_and_row_identities_verified": True,
        "chronological_gaps_and_validation_selection_verified": True,
        "fit_source_and_dependency_lock_hashes_verified": True,
        "mlflow_metrics_thresholds_artifacts_and_registry_verified": True,
        "tests": tests,
        "pytest_seconds": float(suite.attrib["time"]),
        "dataset_sha256": metrics["dataset_sha256"],
    }
    (root / "phase_b_validation.json").write_text(json.dumps(output, indent=2) + "\n")
    print(json.dumps(output, indent=2))


if __name__ == "__main__":
    main()
