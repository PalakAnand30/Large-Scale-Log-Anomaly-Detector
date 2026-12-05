"""Anomaly-class metrics and a block bootstrap that preserves score ties.

PR-AUC is average precision (non-interpolated area), not trapezoidal PR area.
Bootstrap blocks contain all services in consecutive 300-second time intervals.
"""

import numpy as np
import pandas as pd
from sklearn.metrics import average_precision_score, precision_recall_curve, roc_auc_score

METRICS = ("precision", "recall", "f1", "pr_auc", "roc_auc")


def choose_threshold(labels, scores):
    labels, scores = np.asarray(labels, dtype=int), np.asarray(scores, dtype=float)
    if len(np.unique(labels)) != 2 or not np.isfinite(scores).all():
        raise ValueError("threshold tuning requires finite scores and both validation classes")
    precision, recall, thresholds = precision_recall_curve(labels, scores)
    f1 = 2 * precision[:-1] * recall[:-1] / np.maximum(precision[:-1] + recall[:-1], 1e-30)
    # Prefer the highest threshold on ties: fewer flags for the same validation F1.
    index = np.flatnonzero(np.isclose(f1, f1.max(), rtol=0, atol=1e-12))[-1]
    return float(thresholds[index])


def point_metrics(labels, scores, predictions):
    labels = np.asarray(labels, dtype=int)
    predictions = np.asarray(predictions, dtype=bool)
    scores = np.asarray(scores, dtype=float)
    tp = int(np.sum((labels == 1) & predictions))
    fp = int(np.sum((labels == 0) & predictions))
    fn = int(np.sum((labels == 1) & ~predictions))
    return {
        "precision": tp / (tp + fp) if tp + fp else 0.0,
        "recall": tp / (tp + fn) if tp + fn else 0.0,
        "f1": 2 * tp / (2 * tp + fp + fn) if 2 * tp + fp + fn else 0.0,
        "pr_auc": float(average_precision_score(labels, scores)) if labels.sum() else None,
        "roc_auc": float(roc_auc_score(labels, scores)) if len(np.unique(labels)) == 2 else None,
        "true_positives": tp,
        "false_positives": fp,
        "false_negatives": fn,
        "true_negatives": int(np.sum((labels == 0) & ~predictions)),
        "rows": len(labels),
        "positives": int(labels.sum()),
    }


def grouped_metrics(positive, negative, confusion):
    """Vectorized weighted metric calculation; columns are descending unique scores."""
    cumulative_positive = positive.cumsum(axis=1)
    cumulative_negative = negative.cumsum(axis=1)
    total_positive = positive.sum(axis=1)
    total_negative = negative.sum(axis=1)
    precision_at_rank = cumulative_positive / np.maximum(
        cumulative_positive + cumulative_negative, 1e-30
    )
    ap = (precision_at_rank * positive).sum(axis=1) / np.maximum(total_positive, 1e-30)
    # Trapezoidal ROC area, including zero origin and half credit for tied scores.
    before_positive = cumulative_positive - positive
    auc = ((before_positive + cumulative_positive) * negative / 2).sum(axis=1)
    auc /= np.maximum(total_positive * total_negative, 1e-30)
    tp, fp, fn = confusion[:, 0], confusion[:, 1], confusion[:, 2]
    return {
        "precision": tp / np.maximum(tp + fp, 1e-30),
        "recall": tp / np.maximum(tp + fn, 1e-30),
        "f1": 2 * tp / np.maximum(2 * tp + fp + fn, 1e-30),
        "pr_auc": np.where(total_positive > 0, ap, np.nan),
        "roc_auc": np.where((total_positive > 0) & (total_negative > 0), auc, np.nan),
    }


def bootstrap_metrics(
    frame, scores, predictions, label_col="label", *, replicates=1000, block_seconds=300, seed=42
):
    if replicates < 2 or block_seconds < 30:
        raise ValueError("need at least two replicates and blocks at least one window long")
    labels = frame[label_col].to_numpy(dtype=int)
    scores = np.asarray(scores, dtype=float)
    predictions = np.asarray(predictions, dtype=bool)
    if len(labels) == 0 or len(scores) != len(labels) or not np.isfinite(scores).all():
        raise ValueError("invalid metric inputs")
    points = point_metrics(labels, scores, predictions)
    # Keep cross-service dependence and actual time gaps after per-type subsetting.
    blocks, block_values = pd.factorize(frame.window_start.dt.floor(f"{block_seconds}s"), sort=True)
    n_blocks = len(block_values)
    _, ascending_groups = np.unique(scores, return_inverse=True)
    ranks = ascending_groups.max() - ascending_groups
    n_ranks = ranks.max() + 1
    positive = np.zeros((n_blocks, n_ranks))
    negative = np.zeros_like(positive)
    np.add.at(positive, (blocks, ranks), labels)
    np.add.at(negative, (blocks, ranks), 1 - labels)
    confusion = np.zeros((n_blocks, 3))
    np.add.at(confusion[:, 0], blocks, labels * predictions)
    np.add.at(confusion[:, 1], blocks, (1 - labels) * predictions)
    np.add.at(confusion[:, 2], blocks, labels * ~predictions)
    rng = np.random.default_rng(seed)
    samples = {name: [] for name in METRICS}
    for start in range(0, replicates, 32):
        weights = rng.multinomial(
            n_blocks, np.full(n_blocks, 1 / n_blocks), size=min(32, replicates - start)
        )
        estimates = grouped_metrics(weights @ positive, weights @ negative, weights @ confusion)
        for name in METRICS:
            samples[name].extend(estimates[name].tolist())
    intervals = {}
    for name, values in samples.items():
        valid = np.asarray(values)[np.isfinite(values)]
        bounds = np.quantile(valid, [0.025, 0.975]).tolist() if len(valid) else [None, None]
        intervals[name] = {"low": bounds[0], "high": bounds[1], "valid_replicates": len(valid)}
    return {"point": points, "ci95": intervals, "bootstrap_blocks": n_blocks}


def detection_delays(frame, predictions, bursts):
    """Offline closed-window availability proxy; not measured streaming latency.

    Count a burst only when fully inside the test interval. A hit must be a flagged
    service/window containing that burst's events; unrelated nearby flags don't count.
    """
    lower, upper = frame.window_start.min(), frame.window_end.max()
    eligible = bursts.loc[(bursts.burst_start >= lower) & (bursts.burst_end < upper)]
    hits = {}
    for row in frame.loc[np.asarray(predictions, dtype=bool)].itertuples():
        for burst_id in row.burst_ids:
            hits[int(burst_id)] = min(hits.get(int(burst_id), row.window_end), row.window_end)
    output = {}
    for name, group in [("all", eligible), *list(eligible.groupby("anomaly_type"))]:
        delays = [
            (hits[int(row.burst_id)] - row.burst_start).total_seconds()
            for row in group.itertuples()
            if int(row.burst_id) in hits
        ]
        output[name] = {
            "eligible_bursts": len(group),
            "detected_bursts": len(delays),
            "missed_bursts": len(group) - len(delays),
            "median_seconds_detected_only": float(np.median(delays)) if delays else None,
            "p95_seconds_detected_only": float(np.quantile(delays, 0.95)) if delays else None,
        }
    return output
