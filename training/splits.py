"""Time-based splits and explicit contamination checks; no fitting happens here."""

import numpy as np
import pandas as pd


def assert_time_separation(left, right, gap_seconds=30):
    if left.empty or right.empty:
        raise ValueError("split is empty")
    separation = (right.window_start.min() - left.window_end.max()).total_seconds()
    if separation < gap_seconds:
        raise ValueError(f"overlapping or insufficiently purged windows: gap={separation}s")


def chronological_split(frame, train_fraction=0.6, validation_fraction=0.2, gap_seconds=30):
    if gap_seconds < 30:
        raise ValueError("gap must be at least one 30-second window")
    if train_fraction <= 0 or validation_fraction <= 0 or train_fraction + validation_fraction >= 1:
        raise ValueError("invalid split fractions")
    starts = np.sort(frame.window_start.unique())
    first = pd.Timestamp(starts[int(len(starts) * train_fraction)])
    second = pd.Timestamp(starts[int(len(starts) * (train_fraction + validation_fraction))])
    gap = pd.Timedelta(seconds=gap_seconds)
    train = frame.loc[frame.window_end <= first].copy()
    validation = frame.loc[
        (frame.window_start >= first + gap) & (frame.window_end <= second)
    ].copy()
    test = frame.loc[frame.window_start >= second + gap].copy()
    assert_time_separation(train, validation, gap_seconds)
    assert_time_separation(validation, test, gap_seconds)
    assert_time_separation(train, test, gap_seconds)
    return {"train": train, "validation": validation, "test": test}


def exclude_type(splits, anomaly_type):
    """Remove *every* window containing the type, including normal-looking burst events."""
    result = {name: frame.copy() for name, frame in splits.items()}
    for name in ("train", "validation"):
        result[name] = result[name].loc[result[name][f"type_{anomaly_type}"] == 0].copy()
        if result[name].empty:
            raise ValueError(f"no {name} rows after type exclusion")
    return result


def split_summary(splits):
    return {
        name: {
            "rows": len(frame),
            "positive_windows": int(frame.label.sum()),
            "majority_positive_windows": int(frame.label_majority.sum()),
            "window_start_min": frame.window_start.min().isoformat(),
            "window_start_max": frame.window_start.max().isoformat(),
            "window_end_max": frame.window_end.max().isoformat(),
        }
        for name, frame in splits.items()
    }


def temporal_overlap_summary(train, test):
    """Count test windows intersecting a training window of the same service."""
    overlapping = 0
    for service, right in test.groupby("service"):
        left = train.loc[train.service == service].sort_values("window_start")
        if left.empty:
            continue
        starts = left.window_start.to_numpy()
        ends = left.window_end.to_numpy()
        indices = np.searchsorted(starts, right.window_end.to_numpy(), side="left") - 1
        valid = indices >= 0
        overlapping += int(
            np.sum(valid & (ends[np.maximum(indices, 0)] > right.window_start.to_numpy()))
        )
    return {
        "test_windows": len(test),
        "test_windows_overlapping_train": overlapping,
        "fraction_test_windows_overlapping_train": overlapping / len(test),
    }
