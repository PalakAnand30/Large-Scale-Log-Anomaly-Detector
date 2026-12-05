"""Transparent rules and unsupervised fit; all choices use validation only."""

import itertools

import numpy as np
import pandas as pd
from sklearn.ensemble import IsolationForest

from feature_engineering.features import FEATURE_COLUMNS
from training.metrics import choose_threshold, point_metrics

RULE_FEATURES = ("error_rate", "p95_latency_ms", "rare_template_rate")


def rolling_scores(frame, feature, lookback):
    """Prior windows only; order by closing time within each service, shift before rolling."""
    result = pd.Series(index=frame.index, dtype=float)
    floor = {"error_rate": 0.01, "rare_template_rate": 0.01, "p95_latency_ms": 50.0}[feature]
    for _, group in frame.groupby("service"):
        group = group.sort_values("window_end")
        history = group[feature].shift(1).rolling(lookback, min_periods=3)
        mean, std = history.mean(), history.std(ddof=0).clip(lower=floor)
        scores = ((group[feature] - mean) / std).clip(lower=0).fillna(0)
        result.loc[group.index] = scores
    return result


def tune_or_rule(validation, label_col):
    grids = []
    for feature in RULE_FEATURES:
        anchors = [0.05, 0.1, 0.2, 0.5] if feature != "p95_latency_ms" else [300, 500, 1000, 2000]
        grid = np.unique(
            np.r_[np.quantile(validation[feature], [0, 0.5, 0.75, 0.9, 0.95, 0.98, 1]), anchors]
        )
        # '>' plus these values allows the zero rate boundary and an always-false choice.
        grids.append(np.r_[grid, np.inf])
    best_f1, best = -1, None
    y = validation[label_col].to_numpy(dtype=bool)
    values = validation[list(RULE_FEATURES)].to_numpy()
    for thresholds in itertools.product(*grids):
        prediction = np.any(values > thresholds, axis=1)
        tp = np.sum(y & prediction)
        f1 = 2 * tp / max(y.sum() + prediction.sum(), 1)
        if f1 > best_f1 + 1e-12:
            best_f1, best = f1, thresholds
    # JSON has no infinity; None means this feature is disabled.
    return {
        feature: None if not np.isfinite(value) else float(value)
        for feature, value in zip(RULE_FEATURES, best, strict=True)
    }


def or_scores(frame, thresholds):
    # Continuous max relative margin preserves ordering around each chosen boundary.
    # With boundary zero, use a positive domain scale, so zero stays on the normal side.
    margins = []
    for feature, threshold in thresholds.items():
        if threshold is not None:
            scale = max(abs(threshold), 1 if feature == "p95_latency_ms" else 0.01)
            margins.append((frame[feature].to_numpy() - threshold) / scale)
    return np.max(margins, axis=0) if margins else np.full(len(frame), -1.0)


def fit_baselines(splits, label_col, seed=42):
    train, validation, test = (splits[name] for name in ("train", "validation", "test"))
    outputs = {}
    for feature in RULE_FEATURES:
        threshold = choose_threshold(validation[label_col], validation[feature])
        outputs[f"rule_{feature}"] = {
            "validation_scores": validation[feature].to_numpy(),
            "test_scores": test[feature].to_numpy(),
            "threshold": threshold,
            "operator": ">=",
            "params": {"feature": feature},
        }
    thresholds = tune_or_rule(validation, label_col)
    outputs["rule_or"] = {
        "validation_scores": or_scores(validation, thresholds),
        "test_scores": or_scores(test, thresholds),
        "threshold": 0.0,
        "operator": ">",
        "params": {"feature_thresholds": thresholds},
    }
    history = pd.concat([train, validation, test]).sort_values(["window_end", "service"])
    best = None
    for feature, lookback in itertools.product(RULE_FEATURES, (10, 30, 60)):
        scores = rolling_scores(history, feature, lookback)
        threshold = choose_threshold(validation[label_col], scores.loc[validation.index])
        val_scores = scores.loc[validation.index].to_numpy()
        f1 = point_metrics(validation[label_col], val_scores, val_scores >= threshold)["f1"]
        if best is None or f1 > best[0]:
            best = (f1, feature, lookback, threshold, scores)
    _, feature, lookback, threshold, scores = best
    outputs["rolling_zscore"] = {
        "validation_scores": scores.loc[validation.index].to_numpy(),
        "test_scores": scores.loc[test.index].to_numpy(),
        "threshold": threshold,
        "operator": ">=",
        "params": {"feature": feature, "lookback_windows": lookback},
    }
    best = None
    for max_samples in (128, 256, 512):
        model = IsolationForest(
            n_estimators=100,
            max_samples=min(max_samples, len(train)),
            contamination="auto",
            random_state=seed,
            n_jobs=2,
        )
        # Intentionally no y argument; anomalies present in train are not filtered by label.
        model.fit(train[FEATURE_COLUMNS])
        scores = -model.score_samples(validation[FEATURE_COLUMNS])
        threshold = choose_threshold(validation[label_col], scores)
        f1 = point_metrics(validation[label_col], scores, scores >= threshold)["f1"]
        if best is None or f1 > best[0]:
            best = (f1, model, scores, threshold)
    _, model, scores, threshold = best
    outputs["isolation_forest"] = {
        "validation_scores": scores,
        "test_scores": -model.score_samples(test[FEATURE_COLUMNS]),
        "threshold": threshold,
        "operator": ">=",
        "params": model.get_params(),
        "model": model,
    }
    return outputs
