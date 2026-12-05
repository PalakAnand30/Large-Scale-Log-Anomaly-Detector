import numpy as np
import pandas as pd
import pytest
from sklearn.metrics import average_precision_score, f1_score, roc_auc_score

from feature_engineering.features import FEATURE_COLUMNS
from training.baselines import rolling_scores
from training.metrics import (
    bootstrap_metrics,
    choose_threshold,
    detection_delays,
    grouped_metrics,
    point_metrics,
)
from training.splits import assert_time_separation, chronological_split, exclude_type


def temporal_frame(n=120):
    start = pd.date_range("2025-01-01", periods=n, freq="10s")
    frame = pd.DataFrame(
        {
            "window_start": start,
            "window_end": start + pd.Timedelta(seconds=30),
            "label": np.arange(n) % 2,
            "label_majority": np.arange(n) % 2,
            "service": "api",
            "row_key": [str(i) for i in range(n)],
        }
    )
    for kind in ("error_spike", "latency_spike", "rare_template_burst"):
        frame[f"type_{kind}"] = 0
    return frame


def test_time_split_purges_intersecting_events_and_has_full_window_gap():
    frame = temporal_frame()
    splits = chronological_split(frame)
    train, validation, test = (splits[key] for key in ("train", "validation", "test"))
    assert (validation.window_start.min() - train.window_end.max()).total_seconds() >= 30
    assert (test.window_start.min() - validation.window_end.max()).total_seconds() >= 30
    # Exhaustive pairwise interval check would fail for the old random window split.
    for first in train.itertuples():
        assert not (
            (test.window_start < first.window_end) & (test.window_end > first.window_start)
        ).any()
    with pytest.raises(ValueError, match="overlapping"):
        assert_time_separation(train, frame.iloc[[1]], 30)
    with pytest.raises(ValueError, match="gap"):
        chronological_split(frame, gap_seconds=10)


def test_held_out_type_is_absent_from_train_and_validation_but_kept_in_test():
    frame = temporal_frame()
    frame["type_error_spike"] = (np.arange(len(frame)) % 3 == 0).astype(int)
    splits = chronological_split(frame)
    excluded = exclude_type(splits, "error_spike")
    assert excluded["train"].type_error_spike.sum() == 0
    assert excluded["validation"].type_error_spike.sum() == 0
    pd.testing.assert_frame_equal(excluded["test"], splits["test"])
    assert excluded["test"].type_error_spike.sum() > 0


def test_threshold_uses_validation_f1_and_is_not_fixed_at_half():
    assert choose_threshold([0, 0, 1, 1], [0.1, 0.2, 0.3, 0.4]) == 0.3
    with pytest.raises(ValueError, match="both validation"):
        choose_threshold([0, 0], [0.1, 0.2])


def test_metrics_report_anomaly_class_f1_not_weighted_multiclass_f1():
    labels, predictions = [1, 1, 0, 0, 0, 0, 0, 0], [1, 0, 1, 1, 0, 0, 0, 0]
    result = point_metrics(labels, predictions, predictions)
    assert result["f1"] == pytest.approx(0.4)
    assert result["f1"] != f1_score(labels, predictions, average="weighted")
    assert result["pr_auc"] == average_precision_score(labels, predictions)


def test_weighted_rank_metrics_match_sklearn_including_tied_scores():
    labels = np.array([0, 1, 1, 0, 1, 0])
    scores = np.array([0.1, 0.5, 0.5, 0.9, 0.9, 0.1])
    weights = np.array([2, 1, 3, 2, 4, 1])
    _, rank = np.unique(-scores, return_inverse=True)
    positive, negative = np.zeros((1, 3)), np.zeros((1, 3))
    np.add.at(positive[0], rank, labels * weights)
    np.add.at(negative[0], rank, (1 - labels) * weights)
    predictions = scores >= 0.5
    tp = (labels * predictions * weights).sum()
    fp = ((1 - labels) * predictions * weights).sum()
    fn = (labels * ~predictions * weights).sum()
    result = grouped_metrics(positive, negative, np.array([[tp, fp, fn]]))
    assert result["pr_auc"][0] == pytest.approx(
        average_precision_score(labels, scores, sample_weight=weights)
    )
    assert result["roc_auc"][0] == pytest.approx(
        roc_auc_score(labels, scores, sample_weight=weights)
    )
    assert result["f1"][0] == pytest.approx(f1_score(labels, predictions, sample_weight=weights))


def test_bootstrap_resamples_whole_time_blocks_and_all_services_together():
    # Ten correlated service rows in each of two time blocks; row resampling would narrow this CI.
    frame = pd.DataFrame(
        {
            "window_start": [pd.Timestamp("2025-01-01")] * 10
            + [pd.Timestamp("2025-01-01 00:05:00")] * 10,
            "label": [1] * 10 + [0] * 10,
        }
    )
    kwargs = {"replicates": 200, "seed": 42, "block_seconds": 300}
    first = bootstrap_metrics(frame, np.ones(20), np.ones(20, dtype=bool), **kwargs)
    assert first == bootstrap_metrics(frame, np.ones(20), np.ones(20, dtype=bool), **kwargs)
    assert first["bootstrap_blocks"] == 2
    assert first["ci95"]["precision"]["low"] == 0
    assert first["ci95"]["precision"]["high"] == 1


def test_rolling_score_excludes_future_and_current_observation_from_history():
    frame = temporal_frame(10)
    frame["p95_latency_ms"] = np.arange(10, dtype=float)
    original = rolling_scores(frame, "p95_latency_ms", 10)
    assert original.iloc[3] == pytest.approx((3 - 1) / 50)
    changed = frame.copy()
    changed.loc[7:, "p95_latency_ms"] = 1e9
    pd.testing.assert_series_equal(
        original.iloc[:7], rolling_scores(changed, "p95_latency_ms", 10).iloc[:7]
    )


def test_detection_delay_uses_window_end_and_counts_misses():
    start = pd.Timestamp("2025-01-01")
    frame = pd.DataFrame(
        {
            "window_start": [start, start + pd.Timedelta(seconds=90)],
            "window_end": [start + pd.Timedelta(seconds=30), start + pd.Timedelta(seconds=120)],
            "burst_ids": [[1], []],
        }
    )
    bursts = pd.DataFrame(
        {
            "burst_id": [1, 2],
            "anomaly_type": ["error_spike", "latency_spike"],
            "burst_start": [start + pd.Timedelta(seconds=5), start + pd.Timedelta(seconds=70)],
            "burst_end": [start + pd.Timedelta(seconds=10), start + pd.Timedelta(seconds=80)],
        }
    )
    result = detection_delays(frame, [True, True], bursts)["all"]
    assert result["median_seconds_detected_only"] == 25
    assert result["eligible_bursts"] == 2
    assert result["detected_bursts"] == 1
    assert result["missed_bursts"] == 1


def test_real_spark_fit_mlflow_artifact_and_keyed_voting_roundtrip(spark, tmp_path):
    import mlflow

    from training.train_ensemble import train_scenario

    rng = np.random.default_rng(42)
    frame = temporal_frame(160)
    values = rng.random((len(frame), len(FEATURE_COLUMNS)))
    for i, feature in enumerate(FEATURE_COLUMNS):
        frame[feature] = values[:, i]
    frame["label"] = (frame.error_rate > 0.6).astype(int)
    frame["label_majority"] = frame.label
    frame["burst_ids"] = [[] for _ in range(len(frame))]
    splits = {"train": frame.iloc[:90], "validation": frame.iloc[95:125], "test": frame.iloc[130:]}
    old_uri = mlflow.get_tracking_uri()
    try:
        mlflow.set_tracking_uri((tmp_path / "mlruns").as_uri())
        mlflow.set_experiment("phase-b-integration-test")
        with mlflow.start_run(run_name="test_parent"):
            result = train_scenario(
                spark, splits, "label", "chronological_any", tmp_path, smoke=True
            )
        saved = pd.read_parquet(result["predictions_file"])
        artifact = mlflow.pyfunc.load_model(result["models"]["ensemble"]["artifact_uri"])
        # Shuffle input rows to catch any accidental partition-position alignment.
        shuffled = splits["test"].sample(frac=1, random_state=7)
        predicted = artifact.predict(shuffled[FEATURE_COLUMNS].astype(float))
        expected = saved.set_index("row_key").reindex(shuffled.row_key)
        np.testing.assert_allclose(
            predicted.anomaly_score, expected.score_ensemble, rtol=1e-10, atol=1e-10
        )
        np.testing.assert_array_equal(predicted.is_anomaly, expected.prediction_ensemble)
        assert set(result["models"]) == {
            "logistic_regression",
            "random_forest",
            "gbt",
            "ensemble",
            "rule_error_rate",
            "rule_p95_latency_ms",
            "rule_rare_template_rate",
            "rule_or",
            "rolling_zscore",
            "isolation_forest",
        }
        # No model specification can contain a test-fitted threshold or truth input.
        for model in result["models"].values():
            assert "validation_metrics" in model
            assert np.isfinite(model["threshold"])
    finally:
        mlflow.end_run()
        mlflow.set_tracking_uri(old_uri)


def test_overlap_diagnostic_flags_same_service_intersections_only():
    from training.splits import temporal_overlap_summary

    frame = temporal_frame(12)
    train = frame.iloc[[0, 4]].copy()
    test = frame.iloc[[1, 8]].copy()
    result = temporal_overlap_summary(train, test)
    assert result["test_windows_overlapping_train"] == 1
    assert result["fraction_test_windows_overlapping_train"] == 0.5
    test["service"] = "other"
    assert temporal_overlap_summary(train, test)["test_windows_overlapping_train"] == 0
