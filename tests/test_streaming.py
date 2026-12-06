import json

import pytest

from feature_engineering.features import RAW_LOG_SCHEMA, compute_windowed_features, parse_raw_logs
from streaming_inference.common import STREAM_SCHEMA, epoch
from streaming_inference.experiment import expected_windows, load_summary, measured_metrics


def event(second, *, run_id="test", anomalous=False):
    return {
        "run_id": run_id,
        "event_id": second,
        "timestamp": f"2025-01-01T00:00:{second:02d}+00:00",
        "service": "api",
        "level": "ERROR" if anomalous else "INFO",
        "status_code": 500 if anomalous else 200,
        "latency_ms": 1000 if anomalous else 10,
        "message": "fixture",
        "template_id": 100 if anomalous else 0,
        "ground_truth_anomalous": anomalous,
        "anomaly_type": "error_spike" if anomalous else "normal",
        "burst_id": 1 if anomalous else None,
    }


def test_stream_schema_does_not_mutate_the_offline_schema():
    assert "run_id" in STREAM_SCHEMA.fieldNames()
    assert "run_id" not in RAW_LOG_SCHEMA.fieldNames()


def test_finalized_append_stream_keeps_runs_separate_and_matches_batch(spark, tmp_path):
    first = [event(0, run_id="a", anomalous=True), event(5, run_id="a"), event(0, run_id="b")]
    source = tmp_path / "input"
    source.mkdir()
    (source / "first.json").write_text("\n".join(json.dumps(row) for row in first) + "\n")
    stream = spark.readStream.schema(STREAM_SCHEMA).json(str(source))
    features = compute_windowed_features(
        parse_raw_logs(stream),
        watermark="5 seconds",
        group_columns=("run_id", "service"),
        include_event_metadata=True,
    )
    query = (
        features.writeStream.format("memory")
        .outputMode("append")
        .queryName("finalized_test")
        .option("checkpointLocation", str(tmp_path / "checkpoint"))
        .start()
    )
    try:
        query.processAllAvailable()
        assert spark.table("finalized_test").count() == 0
        clock = event(59, run_id="clock")
        clock["timestamp"] = "2025-01-01T00:02:00+00:00"
        clock["service"] = "__watermark_clock__"
        (source / "clock.json").write_text(json.dumps(clock) + "\n")
        query.processAllAvailable()
        actual = spark.table("finalized_test").filter("service = 'api'")
        expected = compute_windowed_features(
            parse_raw_logs(spark.createDataFrame(first, STREAM_SCHEMA)),
            group_columns=("run_id", "service"),
            include_event_metadata=True,
        )
        columns = expected.columns
        assert (
            actual.select(columns).orderBy("window_start", "run_id").collect()
            == expected.select(columns).orderBy("window_start", "run_id").collect()
        )
        rows = actual.filter("window_start = TIMESTAMP '2025-01-01'").orderBy("run_id").collect()
        assert [row.request_count for row in rows] == [2, 1]
        assert [row.label for row in rows] == [1, 0]
    finally:
        query.stop()
        spark.catalog.dropTempView("finalized_test")


def test_dashboard_deduplicates_windows_filters_runs_and_imports_without_kafka(monkeypatch):
    from dashboard.app import WindowStore, create_app

    store = WindowStore(capacity=2)
    row = {
        "run_id": "one",
        "service": "api",
        "window_start": "2025-01-01T00:00:00+00:00",
        "window_end": "2025-01-01T00:00:30+00:00",
        "finalized": True,
        "is_anomaly": True,
    }
    store.accept(row)
    store.accept(row)
    assert store.snapshot()["total_windows"] == 1
    assert store.snapshot()["duplicate_messages"] == 1
    store.accept(dict(row, run_id="two", is_anomaly=False))
    assert store.snapshot("two")["anomalous_windows"] == 0
    store.accept(dict(row, run_id="three"))
    assert store.snapshot("one")["total_windows"] == 0
    with pytest.raises(ValueError, match="finalized"):
        store.accept(dict(row, finalized=False))
    app = create_app(start_consumer=False, store=store)
    client = app.test_client()
    assert client.get("/health").status_code == 200
    assert client.get("/ready").status_code == 503
    assert client.get("/api/anomalies?run_id=three").json["total_windows"] == 1
    store.connected.set()
    assert client.get("/ready").status_code == 200


def test_independent_truth_and_latency_use_earliest_broker_append_not_window_start():
    events = [event(5, anomalous=True), event(15)]
    truth, bursts = expected_windows(events)
    records = {}
    for key, window in truth.items():
        score = 0.9 if window["anomaly_count"] else 0.1
        records[key] = {
            "request_count": window["count"],
            "label": bool(window["anomaly_count"]),
            "_topic_append_epoch": key[3] + 8,
            "anomaly_score": score,
            "is_anomaly": score > 0.5,
            "ensemble_score": score,
            "ensemble_is_anomaly": score > 0.5,
            "isolation_score": score,
            "isolation_is_anomaly": score > 0.5,
            "rule_or_score": score,
            "rule_or_is_anomaly": score > 0.5,
        }
    result = measured_metrics(events, records, truth, bursts)
    assert result["ground_truth_window_mismatches"] == 0
    assert result["event_to_first_final_result_latency"]["p50_seconds"] == 13
    assert result["event_to_first_final_result_latency"]["p95_seconds"] == 13
    assert result["detectors"]["ensemble"]["median_time_to_detect_seconds_detected_only"] == 13
    assert result["detectors"]["ensemble"]["window_metrics_observed_only"]["f1"] == 1
    other, _ = expected_windows([dict(events[0], run_id="another")])
    assert not set(other) & set(truth)
    for row in records.values():
        row["_topic_append_epoch"] = epoch(events[0]["timestamp"]) - 100
    with pytest.raises(ValueError, match="Negative"):
        measured_metrics(events, records, truth, bursts)


def test_load_criterion_rejects_growth_and_accepts_periodic_batch_lag():
    def samples(drift):
        return [
            {
                "at_epoch": 1000 + second,
                "lag_events": (second % 10) * 1000 + drift * second,
                "batch_id": second // 10,
                "source_consumed_total": (second // 10) * (10000 - drift * 10),
                "batch_observed_epoch": 1000 + (second // 10) * 10,
            }
            for second in range(0, 91, 2)
        ]

    assert load_summary(samples(0), 1000, 1090, 1000, 1000)["stable"]
    overloaded = load_summary(samples(300), 1000, 1090, 1000, 1000)
    assert not overloaded["stable"]
    assert overloaded["steady_input_processing_events_per_second"] == pytest.approx(700)


def test_kafka_ack_callbacks_preserve_event_identity_when_completed_out_of_order():
    from types import SimpleNamespace

    from kafka.future import Future

    from streaming_inference.experiment import attach_delivery_callback

    received = []
    first, second = Future(), Future()

    def callback(metadata, event_id):
        received.append((event_id, metadata.partition, metadata.offset))

    attach_delivery_callback(first, 1, callback)
    attach_delivery_callback(second, 2, callback)
    second.success(SimpleNamespace(partition=4, offset=22))
    first.success(SimpleNamespace(partition=3, offset=11))
    assert received == [(2, 4, 22), (1, 3, 11)]
