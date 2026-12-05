"""Evaluate saved, validation-tuned predictions without fitting or changing thresholds."""

import argparse
import hashlib
import json
import logging
import time
from pathlib import Path

import mlflow
import pandas as pd

from training.data import ANOMALY_TYPES, per_type_mask
from training.metrics import METRICS, bootstrap_metrics, detection_delays
from training.train_ensemble import dump_json

LOGGER = logging.getLogger(__name__)


def evaluate_saved(output_dir=Path("results"), *, replicates=1000, block_seconds=300):
    started = time.perf_counter()
    training = json.loads((output_dir / "training_runs.json").read_text())
    if not training["complete"]:
        raise ValueError("training is incomplete; refusing to report partial evaluation")
    mlflow.set_tracking_uri(training["tracking_uri"])
    bursts = pd.read_parquet(output_dir / "predictions" / "bursts.parquet")
    results = {
        "schema_version": 1,
        "dataset_sha256": training["dataset"]["sha256"],
        "smoke": training["smoke"],
        "selection": training["selection"],
        "bootstrap": {
            "replicates": replicates,
            "block_seconds": block_seconds,
            "confidence_level": 0.95,
            "seed": 42,
            "method": "non-overlapping time blocks, sampled with replacement; all services together",
        },
        "metric_definitions": {
            "positive_class": "anomalous (label=1)",
            "pr_auc": "average precision; sum of precision weighted by recall increments, with tied scores grouped",
            "zero_division": "precision/recall/F1 = 0 when denominator is zero; undefined AUC = null",
            "per_type": "pure target-type windows plus entirely normal windows; mixed/other types excluded",
            "time_to_detect": "burst start to first flagged containing window END; closed-window offline proxy, not streaming latency; missed bursts reported separately",
        },
        "scenarios": {},
        "training_parent_run_id": training["parent_run_id"],
        "measured_training_seconds": training["measured_training_seconds"],
    }
    with mlflow.start_run(run_id=training["parent_run_id"]):
        for scenario, info in training["scenarios"].items():
            LOGGER.info("Evaluating %s", scenario)
            path = Path(info["predictions_file"])
            if hashlib.sha256(path.read_bytes()).hexdigest() != info["predictions_sha256"]:
                raise ValueError(f"prediction checksum mismatch: {path}")
            frame = pd.read_parquet(path)
            label_col = info["label_col"]
            scenario_result = {
                "label_col": label_col,
                "diagnostic": info["diagnostic"],
                "splits": info["splits"],
                "models": {},
            }
            for name, metadata in info["models"].items():
                scores = frame[f"score_{name}"].to_numpy()
                predictions = frame[f"prediction_{name}"].to_numpy(dtype=bool)
                metrics = bootstrap_metrics(
                    frame,
                    scores,
                    predictions,
                    label_col,
                    replicates=replicates,
                    block_seconds=block_seconds,
                )
                item = {
                    "threshold": metadata["threshold"],
                    "operator": metadata["operator"],
                    "validation": metadata.get("validation_metrics"),
                    "test": metrics,
                    "per_anomaly_type": {},
                    "time_to_detect": detection_delays(frame, predictions, bursts),
                    "mlflow_run_id": metadata["run_id"],
                }
                if not info["diagnostic"]:
                    for kind in ANOMALY_TYPES:
                        mask = per_type_mask(frame, kind).to_numpy()
                        item["per_anomaly_type"][kind] = bootstrap_metrics(
                            frame.loc[mask],
                            scores[mask],
                            predictions[mask],
                            label_col,
                            replicates=replicates,
                            block_seconds=block_seconds,
                        )
                scenario_result["models"][name] = item
                with mlflow.start_run(run_id=metadata["run_id"], nested=True):
                    mlflow.log_params(
                        {
                            "bootstrap_replicates": replicates,
                            "bootstrap_block_seconds": block_seconds,
                            "bootstrap_seed": 42,
                        }
                    )
                    logged = {
                        f"test_{key}": value
                        for key, value in metrics["point"].items()
                        if value is not None
                    }
                    for key in METRICS:
                        logged.update(
                            {
                                f"test_{key}_ci95_{side}": metrics["ci95"][key][side]
                                for side in ("low", "high")
                                if metrics["ci95"][key][side] is not None
                            }
                        )
                    mlflow.log_metrics(logged)
                    mlflow.log_dict(item, "offline_evaluation.json")
            results["scenarios"][scenario] = scenario_result
        random_result = results["scenarios"]["leakage_random_80"]["models"]
        chronological = results["scenarios"]["leakage_chronological_80"]["models"]
        # Report signed differences, without presuming that random split is better.
        results["leakage_comparison"] = {
            "temporal_overlap": {
                key: training["scenarios"][key]["train_test_temporal_overlap"]
                for key in ("leakage_random_80", "leakage_chronological_80")
            },
            "comparison": "matched 80/20 fits, same model settings and threshold 0.5; different test composition",
            "delta_random_minus_chronological": {
                name: {
                    metric: random_result[name]["test"]["point"][metric]
                    - chronological[name]["test"]["point"][metric]
                    for metric in METRICS
                }
                for name in random_result
            },
        }
        results["measured_evaluation_seconds"] = time.perf_counter() - started
        dump_json(output_dir / "offline_metrics.json", results)
        mlflow.log_artifact(str(output_dir / "offline_metrics.json"))
    from training.report import render_report

    render_report(output_dir)
    return results


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, default=Path("results"))
    parser.add_argument("--bootstrap-replicates", type=int, default=1000)
    parser.add_argument("--block-seconds", type=int, default=300)
    args = parser.parse_args()
    evaluate_saved(
        args.output_dir, replicates=args.bootstrap_replicates, block_seconds=args.block_seconds
    )


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
    main()
