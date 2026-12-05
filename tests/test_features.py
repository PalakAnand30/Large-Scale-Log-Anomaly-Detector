import json
from datetime import datetime

import pytest

from feature_engineering.features import (
    FEATURE_COLUMNS,
    RAW_LOG_SCHEMA,
    assemble_feature_vector,
    compute_windowed_features,
    parse_raw_logs,
)


def event(second, *, service="api", latency=10, template=0, status=200, anomalous=False):
    return {
        "timestamp": f"2025-01-01T00:00:{second:02d}+00:00",
        "service": service,
        "level": "ERROR" if status >= 500 else "INFO",
        "status_code": status,
        "latency_ms": latency,
        "message": "fixture",
        "template_id": template,
        "ground_truth_anomalous": anomalous,
    }


@pytest.fixture
def events():
    return [
        event(0),
        event(5, latency=20),
        event(10, latency=100, template=100, status=500),
        event(15, latency=200, template=200, anomalous=True),
        event(31, latency=30, template=201),
        event(5, service="other", latency=999),
    ]


def test_hand_computed_features_and_vector(spark, events):
    features = compute_windowed_features(
        parse_raw_logs(spark.createDataFrame(events, RAW_LOG_SCHEMA))
    )
    row = features.filter(
        "service = 'api' AND window_start = TIMESTAMP '2025-01-01 00:00:00'"
    ).first()
    assert row.request_count == 4
    assert row.error_rate == 0.25
    assert row.avg_latency_ms == 82.5
    assert row.p95_latency_ms == 200
    assert row.distinct_template_count == 3
    assert row.rare_template_count == 1
    assert row.rare_template_rate == 0.25
    assert row.label == 1
    assert row.anomalous_event_count == 1
    assert row.anomaly_fraction == 0.25
    assert row.label_majority == 0
    assert "status_5xx_rate" not in FEATURE_COLUMNS
    assert "status_5xx_rate" not in features.columns
    assembled = (
        assemble_feature_vector(features)
        .filter("service = 'api' AND window_start = TIMESTAMP '2025-01-01 00:00:00'")
        .first()
    )
    assert list(assembled.features) == [float(row[column]) for column in FEATURE_COLUMNS]
    assert not {"label", "anomaly_type", "anomaly_fraction", "burst_id"} & set(FEATURE_COLUMNS)


@pytest.mark.parametrize(
    "labels,any_label,majority",
    [
        ([False, False], 0, 0),
        ([None, False], 0, 0),
        ([True, False], 1, 1),
        ([True, False, False], 1, 0),
        ([True, True], 1, 1),
    ],
)
def test_window_labels(spark, labels, any_label, majority):
    events = [event(i, anomalous=label) for i, label in enumerate(labels)]
    rows = compute_windowed_features(
        parse_raw_logs(spark.createDataFrame(events, RAW_LOG_SCHEMA))
    ).collect()
    assert rows
    assert all(row.label == any_label and row.label_majority == majority for row in rows)


def test_batch_and_real_streaming_have_identical_windows(spark, events, tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    # Split across microbatches to exercise stateful aggregation, including repeated templates.
    (source / "first.json").write_text("\n".join(json.dumps(row) for row in events[:3]) + "\n")
    batch = compute_windowed_features(parse_raw_logs(spark.createDataFrame(events, RAW_LOG_SCHEMA)))
    stream = spark.readStream.schema(RAW_LOG_SCHEMA).json(str(source))
    features = compute_windowed_features(parse_raw_logs(stream))
    query = (
        features.writeStream.format("memory")
        .queryName("parity_windows")
        .outputMode("complete")
        .option("checkpointLocation", str(tmp_path / "checkpoint"))
        .start()
    )
    try:
        query.processAllAvailable()
        (source / "second.json").write_text("\n".join(json.dumps(row) for row in events[3:]) + "\n")
        query.processAllAvailable()
        columns = batch.columns
        batch_rows = batch.select(columns).orderBy("window_start", "service").collect()
        stream_rows = (
            spark.table("parity_windows")
            .select(columns)
            .orderBy("window_start", "service")
            .collect()
        )
        assert batch_rows == stream_rows
        # Half-open windows: the event at 31s cannot enter the window ending at 30s.
        row = next(
            row
            for row in stream_rows
            if row.window_start == datetime(2025, 1, 1) and row.service == "api"
        )
        assert row.request_count == 4
    finally:
        query.stop()
        spark.catalog.dropTempView("parity_windows")
