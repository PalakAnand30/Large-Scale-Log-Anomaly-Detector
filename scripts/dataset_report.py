"""Print measured Phase A evidence and verify saved raw data integrity."""

import hashlib
import json
from pathlib import Path


def main():
    evidence = json.loads(Path("results/dataset_metrics.json").read_text())
    manifest = json.loads(Path("data/manifest.json").read_text())
    if evidence["dataset"] != manifest:
        raise SystemExit("Manifest and saved evidence disagree; rerun make data")
    digest = hashlib.sha256()
    with Path(manifest["raw_file"]).open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    if digest.hexdigest() != manifest["sha256"]:
        raise SystemExit("Raw dataset checksum mismatch; rerun make data")
    print(f"Seed: {manifest['seed']}")
    print(f"Events: {manifest['event_count']:,}")
    print(f"Windows: {manifest['number_of_windows']:,}")
    print(f"Any-event positive rate: {manifest['positive_rate']:.6%}")
    print(f"Majority positive rate: {manifest['majority_positive_rate']:.6%}")
    print(f"Anomalous events by type: {manifest['counts_per_anomaly_type']}")
    print(f"Dataset SHA-256: {manifest['sha256']} (verified)")
    print(f"Measured seconds: {evidence['measured_seconds']}")
    print("No model training or evaluation has been performed in Phase A.")


if __name__ == "__main__":
    main()
