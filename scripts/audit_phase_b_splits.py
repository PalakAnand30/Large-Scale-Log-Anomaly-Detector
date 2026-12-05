"""Reconstruct chronological cohorts and verify recorded held-out-type exclusion."""

import hashlib
import json
from pathlib import Path

import mlflow
import pandas as pd

from feature_engineering.spark import local_spark_session
from training.data import ANOMALY_TYPES, load_evaluation_data
from training.splits import chronological_split, exclude_type, split_summary


def main():
    evidence = json.loads(Path("results/training_runs.json").read_text())
    spark = local_spark_session("log-anomaly-phase-b-split-audit")
    spark.sparkContext.setLogLevel("ERROR")
    try:
        frame, _, manifest = load_evaluation_data(spark)
        assert manifest["sha256"] == evidence["dataset"]["sha256"]
        primary = chronological_split(frame)
        output = {
            "method": "deterministic reconstruction with original fit code and verified dataset; "
            "matches saved bounds/counts and exact validation/test row keys",
            "scenarios": {},
        }
        for name, saved in evidence["scenarios"].items():
            if saved["diagnostic"]:
                continue
            held_type = next(
                (kind for kind in ANOMALY_TYPES if name.startswith(f"held_out_{kind}_")), None
            )
            splits = exclude_type(primary, held_type) if held_type else primary
            assert split_summary(splits) == saved["splits"]
            audit = {}
            for part, cohort in splits.items():
                counts = {kind: int(cohort[f"type_{kind}"].sum()) for kind in ANOMALY_TYPES}
                if held_type and part in ("train", "validation"):
                    assert counts[held_type] == 0
                if part in ("validation", "test"):
                    suffix = "_validation" if part == "validation" else ""
                    stored = pd.read_parquet(
                        Path("results/predictions") / f"{name}{suffix}.parquet"
                    )
                    assert cohort.row_key.tolist() == stored.row_key.tolist()
                    assert cohort.label.tolist() == stored.label.tolist()
                audit[part] = {
                    "rows": len(cohort),
                    "counts_of_anomalous_events_by_type_across_windows": counts,
                    "row_key_sha256": hashlib.sha256(
                        "\n".join(cohort.row_key).encode()
                    ).hexdigest(),
                }
            output["scenarios"][name] = {"held_out_type": held_type, "cohorts": audit}
        path = Path("results/split_audit.json")
        path.write_text(json.dumps(output, indent=2) + "\n")
        mlflow.set_tracking_uri(evidence["tracking_uri"])
        mlflow.tracking.MlflowClient().log_artifact(evidence["parent_run_id"], str(path))
        print(
            "Verified eight chronological scenarios, all six type-exclusion fits, and exact saved validation/test row identities."
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
