import hashlib
import json
import random

import pytest

from feature_engineering.build_training_data import (
    build_dataset,
    generate_offline_dataset,
    write_jsonl,
)
from ingestion.log_producer import DEFAULT_START_TIME, iter_log_events, run_producer


def test_seed_reproduces_complete_files_without_global_rng_mutation(tmp_path):
    state = random.getstate()
    one = generate_offline_dataset(2000, seed=42)
    two = generate_offline_dataset(2000, seed=42)
    other = generate_offline_dataset(2000, seed=43)
    assert one == two
    assert one != other
    assert random.getstate() == state
    first = write_jsonl(one, tmp_path / "first.jsonl")
    second = write_jsonl(two, tmp_path / "second.jsonl")
    assert first["sha256"] == second["sha256"]
    assert (tmp_path / "first.jsonl").read_bytes() == (tmp_path / "second.jsonl").read_bytes()
    assert one[0]["timestamp"] == DEFAULT_START_TIME
    assert one[1]["timestamp"] == "2025-01-01T00:00:00.500000+00:00"
    assert len({row["event_id"] for row in one}) == len(one)
    assert sum(first["counts_per_anomaly_type"].values()) + first["normal_event_count"] == 2000
    assert all((row["anomaly_type"] != "normal") == row["ground_truth_anomalous"] for row in one)


def test_live_producer_and_offline_source_match(monkeypatch):
    import kafka

    from ingestion import log_producer

    sent = []

    class FakeProducer:
        def __init__(self, **kwargs):
            pass

        def send(self, topic, key, value):
            sent.append(value)

        def flush(self):
            pass

        def close(self):
            pass

    monkeypatch.setattr(kafka, "KafkaProducer", FakeProducer)
    monkeypatch.setattr(log_producer.time, "sleep", lambda _: None)
    run_producer(
        events_per_second=10,
        anomaly_probability=0.1,
        seed=17,
        start_time=DEFAULT_START_TIME,
        duration=2,
    )
    assert sent == generate_offline_dataset(20, 0.1, seed=17, events_per_second=10)


@pytest.mark.parametrize(
    "settings",
    [
        {"n_events": -1},
        {"events_per_second": 0},
        {"events_per_second": float("nan")},
        {"anomaly_probability": -0.1},
        {"anomaly_probability": 1.1},
        {"start_time": "2025-01-01T00:00:00"},
    ],
)
def test_invalid_generation_settings_fail(settings):
    args = {"n_events": 10, **settings}
    with pytest.raises(ValueError):
        list(iter_log_events(**args))


def test_manifest_matches_saved_events_and_spark_table(spark, tmp_path):
    output = tmp_path / "data"
    results = tmp_path / "results"
    manifest = build_dataset(
        n_events=120,
        seed=42,
        anomaly_probability=0.1,
        output_dir=output,
        results_dir=results,
        spark=spark,
    )
    raw = output / "raw_logs" / "synthetic_logs.jsonl"
    events = [json.loads(line) for line in raw.read_text().splitlines()]
    assert manifest["sha256"] == hashlib.sha256(raw.read_bytes()).hexdigest()
    assert manifest["event_count"] == len(events) == 120
    for mode, count in manifest["counts_per_anomaly_type"].items():
        assert count == sum(row["anomaly_type"] == mode for row in events)
    features = spark.read.parquet(str(output / "window_features.parquet"))
    rows = features.collect()
    assert manifest["number_of_windows"] == len(rows)
    assert manifest["positive_rate"] == sum(row.label for row in rows) / len(rows)
    assert json.loads((output / "manifest.json").read_text()) == manifest
    assert json.loads((results / "dataset_metrics.json").read_text())["dataset"] == manifest
    assert manifest["spark_config"]["driver_memory"] == "1g"


def test_macos_metadata_is_ignored_at_any_depth():
    import subprocess

    result = subprocess.run(
        ["git", "check-ignore", "--no-index", ".DS_Store", "some/nested/.DS_Store"],
        check=True,
        capture_output=True,
        text=True,
    )
    assert result.stdout.splitlines() == [".DS_Store", "some/nested/.DS_Store"]
