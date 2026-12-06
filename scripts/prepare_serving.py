"""Export frozen Phase B artifacts without fitting or changing thresholds."""

import hashlib
import json
import shutil
from pathlib import Path

import mlflow


def main():
    training = json.loads(Path("results/training_runs.json").read_text())
    if not training["complete"] or training["smoke"]:
        raise SystemExit("A complete measured Phase B run is required")
    mlflow.set_tracking_uri(training["tracking_uri"])
    primary = training["scenarios"]["chronological_any"]["models"]
    sources = {
        "selected_model": training["selection"]["artifact_uri"],
        "ensemble_model": primary["ensemble"]["artifact_uri"],
        "isolation_forest_model": primary["isolation_forest"]["artifact_uri"],
    }
    destination = Path("data/serving_bundle")
    destination.mkdir(parents=True, exist_ok=True)
    for name, uri in sources.items():
        source = Path(mlflow.artifacts.download_artifacts(artifact_uri=uri))
        shutil.copytree(source, destination / name, dirs_exist_ok=True)
    files = {
        str(p.relative_to(destination)): hashlib.sha256(p.read_bytes()).hexdigest()
        for p in destination.rglob("*")
        if p.is_file() and p.name != "manifest.json"
    }
    manifest = {
        "dataset_sha256": training["dataset"]["sha256"],
        "phase_b_parent_run_id": training["parent_run_id"],
        "selected_name": training["selection"]["registered_model"],
        "selected_threshold": primary[training["selection"]["registered_model"]]["threshold"],
        "ensemble_threshold": primary["ensemble"]["threshold"],
        "isolation_forest_threshold": primary["isolation_forest"]["threshold"],
        "rule_or_parameters": primary["rule_or"]["params"],
        "source_artifact_uris": sources,
        "file_sha256": files,
    }
    (destination / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    Path("results/serving_manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    print(f"Exported {len(files)} files from frozen Phase B artifacts; no training performed.")


if __name__ == "__main__":
    main()
