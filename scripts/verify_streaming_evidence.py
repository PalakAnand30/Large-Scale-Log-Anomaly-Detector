"""Recheck measured Kafka evidence against ground truth and independent metric functions."""

import hashlib
import json
import xml.etree.ElementTree as ET
from pathlib import Path

import numpy as np
from PIL import Image
from sklearn.metrics import f1_score, precision_score, recall_score

from ingestion.log_producer import iter_log_events
from streaming_inference.common import epoch, window_key, write_json
from streaming_inference.experiment import DETECTORS, containing_keys, expected_windows
from streaming_inference.report import mapped_path


def digest(path):
    value = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            value.update(block)
    return value.hexdigest()


def main():
    metrics = json.loads(Path("results/streaming_metrics.json").read_text())
    primary = metrics["primary"]
    assert primary["passed"] and primary["input_events"] == 30000
    assert primary["manifest"]["duration_seconds"] == 600
    assert primary["manifest"]["target_events_per_second"] == 50
    verified_files = 0
    for run in [
        primary,
        *metrics.get("earlier_primary_runs", []),
        *metrics["load_tests"],
        *metrics["smoke_checks"],
    ]:
        for item in run["evidence_files"].values():
            assert digest(mapped_path(item["path"])) == item["sha256"]
            verified_files += 1
    path = mapped_path(primary["evidence_files"]["produced.jsonl"]["path"])
    events = [json.loads(line) for line in path.read_text().splitlines()]
    regenerated = iter_log_events(
        len(events),
        seed=primary["manifest"]["seed"],
        anomaly_probability=primary["manifest"]["anomaly_probability_per_normal_state_event"],
        events_per_second=primary["manifest"]["target_events_per_second"],
    )
    for saved, generated in zip(events, regenerated, strict=True):
        for field in generated:
            if field != "timestamp":
                assert saved[field] == generated[field], field
    acknowledgements = [
        json.loads(line)
        for line in mapped_path(primary["evidence_files"]["acks.jsonl"]["path"])
        .read_text()
        .splitlines()
    ]
    assert len(acknowledgements) == len(events)
    assert {row["event_id"] for row in acknowledgements} == set(range(len(events)))
    truth, bursts = expected_windows(events)
    records = {}
    with mapped_path(primary["evidence_files"]["results.jsonl"]["path"]).open() as handle:
        for line in handle:
            row = json.loads(line)
            assert row["_topic_append_epoch"] + 0.002 >= row["published_at_epoch"]
            assert row["_collector_received_epoch"] >= row["_topic_append_epoch"]
            records.setdefault(window_key(row), row)
    assert set(truth) == set(records)
    assert primary["input_events_confirmed_consumed_by_source_offsets"] == len(events)
    ordered = list(truth)
    labels = [truth[key]["anomaly_count"] > 0 for key in ordered]
    for key in ordered:
        assert records[key]["finalized"] is True
        assert records[key]["request_count"] == truth[key]["count"]
        assert records[key]["anomalous_event_count"] == truth[key]["anomaly_count"]
        assert bool(records[key]["label"]) == bool(truth[key]["anomaly_count"])
    for name, (_, flag) in DETECTORS.items():
        predictions = [records[key][flag] for key in ordered]
        reference = {
            "precision": precision_score(labels, predictions, zero_division=0),
            "recall": recall_score(labels, predictions, zero_division=0),
            "f1": f1_score(labels, predictions, zero_division=0),
        }
        saved = primary["detectors"][name]["window_metrics_observed_only"]
        for metric, value in reference.items():
            assert np.isclose(saved[metric], value, atol=1e-12, rtol=1e-12)
    assert np.isclose(
        metrics["always_positive_reference"]["f1"],
        f1_score(labels, [True] * len(labels), zero_division=0),
    )
    latencies = [
        min(records[key]["_topic_append_epoch"] for key in containing_keys(event))
        - epoch(event["timestamp"])
        for event in events
    ]
    assert min(latencies) >= 0
    latency = primary["event_to_first_final_result_latency"]
    assert np.isclose(np.median(latencies), latency["p50_seconds"])
    assert np.isclose(np.quantile(latencies, 0.95), latency["p95_seconds"])
    assert primary["batch_replay"]["passed"]
    assert not any(primary["batch_replay"]["prediction_flag_differences"].values())
    assert len(bursts) == primary["detectors"]["ensemble"]["eligible_bursts"]
    for path, expected in metrics["model_manifest"]["file_sha256"].items():
        assert digest(Path("data/serving_bundle") / path) == expected
    for path, expected in metrics["provenance"].items():
        assert digest(Path(path)) == expected, path
    screenshot_info = {}
    for name in ("primary_dashboard.png", "primary_mlflow.png"):
        path = Path("docs/images") / name
        with Image.open(path) as picture:
            picture.verify()
        with Image.open(path) as picture:
            assert picture.width >= 1000 and picture.height >= 600
            screenshot_info[name] = {
                "width": picture.width,
                "height": picture.height,
                "sha256": digest(path),
            }
    suite = ET.parse("results/unit_tests.xml").getroot().find("testsuite")
    tests = {key: int(suite.attrib[key]) for key in ("tests", "failures", "errors", "skipped")}
    assert tests["failures"] == tests["errors"] == tests["skipped"] == 0
    result = {
        "primary_events_verified": len(events),
        "primary_windows_verified": len(truth),
        "seeded_payload_fields_reproduced": True,
        "kafka_acknowledgement_identities_verified": True,
        "saved_evidence_file_hashes_verified": verified_files,
        "metrics_verified_against_sklearn": True,
        "latency_quantiles_recomputed_from_broker_timestamps": True,
        "batch_replay_prediction_equivalence_verified": True,
        "frozen_model_file_hashes_verified": True,
        "provenance_hashes_verified": True,
        "screenshots": screenshot_info,
        "tests": tests,
        "pytest_seconds": float(suite.attrib["time"]),
    }
    write_json("results/streaming_validation.json", result)
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
