"""Generate Phase B tables and scientific figures from saved results/predictions."""

import argparse
import json
from pathlib import Path

import matplotlib
import mlflow

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from sklearn.metrics import precision_recall_curve

from training.data import ANOMALY_TYPES
from training.train_ensemble import BASELINES


def cell(item, metric):
    value, interval = item["point"][metric], item["ci95"][metric]
    if value is None:
        return "undefined"
    return f"{value:.3f} [{interval['low']:.3f}, {interval['high']:.3f}]"


def render_report(output_dir=Path("results")):
    results = json.loads((output_dir / "offline_metrics.json").read_text())
    training = json.loads((output_dir / "training_runs.json").read_text())
    primary = results["scenarios"]["chronological_any"]["models"]
    selection = results["selection"]
    lines = [
        "# Phase B measured offline results",
        "",
        "All figures below are generated from saved evidence.",
        "",
        "PR-AUC means average precision. Brackets are 95% time-block bootstrap confidence intervals.",
        "",
        "| Detector | Precision | Recall | F1 | PR-AUC | ROC-AUC |",
        "|---|---:|---:|---:|---:|---:|",
    ]
    for name, item in primary.items():
        lines.append(
            f"| {name} | "
            + " | ".join(
                cell(item["test"], key)
                for key in ("precision", "recall", "f1", "pr_auc", "roc_auc")
            )
            + " |"
        )
    lines += [
        "",
        f"Validation-selected baseline: **{selection['best_baseline']}** "
        f"(F1 {selection['baseline_validation_f1']:.6f}). Best ML: **{selection['best_ml_model']}** "
        f"(F1 {selection['best_ml_validation_f1']:.6f}).",
        f"Registered **{selection['registered_model']}** as `{selection['registry_name']}` "
        f"version `{selection['registry_version']}` with alias `{selection['alias']}`. "
        f"Strict validation improvement over the baseline: **{selection['beats_best_baseline']}**.",
        "",
        "## Held-out anomaly types",
        "",
        "Training AND validation exclude all windows containing the held-out type. "
        "Test retains every type. Target-only metrics use pure held-out-type windows plus normal controls.",
        "",
        "| Held-out type | Detector | Overall test F1 | Target-only recall | Target-only PR-AUC |",
        "|---|---|---:|---:|---:|",
    ]
    heldout_plot = []
    for kind in ANOMALY_TYPES:
        models = results["scenarios"][f"held_out_{kind}_any"]["models"]
        best = max(BASELINES, key=lambda name: models[name]["validation"]["f1"])
        heldout_plot.append(
            (
                kind,
                models["ensemble"]["per_anomaly_type"][kind]["point"]["recall"],
                models[best]["per_anomaly_type"][kind]["point"]["recall"],
            )
        )
        for name in ("ensemble", best):
            item = models[name]
            lines.append(
                f"| {kind} | {name} | {cell(item['test'], 'f1')} | "
                f"{cell(item['per_anomaly_type'][kind], 'recall')} | "
                f"{cell(item['per_anomaly_type'][kind], 'pr_auc')} |"
            )
    lines += [
        "",
        "## Stricter labels",
        "",
        "The models and thresholds below were refitted/retuned for "
        "the at-least-50% definition using the same temporal splits. These are separate tasks.",
        "",
        "| Detector | Majority-label F1 | Majority-label PR-AUC |",
        "|---|---:|---:|",
    ]
    for name, item in results["scenarios"]["chronological_majority"]["models"].items():
        lines.append(f"| {name} | {cell(item['test'], 'f1')} | {cell(item['test'], 'pr_auc')} |")
    lines += [
        "",
        "## Legacy split diagnostic",
        "",
        "Matched 80/20 training sizes and fixed 0.5 thresholds; "
        "different test compositions mean this is a diagnostic, not a causal estimate. "
        "Positive deltas indicate inflation; negative deltas indicate lower random-split scores.",
        "",
        "| Model | Chronological F1 | Random-split F1 | F1 difference | PR-AUC difference |",
        "|---|---:|---:|---:|---:|",
    ]
    for name, delta in results["leakage_comparison"]["delta_random_minus_chronological"].items():
        chrono = results["scenarios"]["leakage_chronological_80"]["models"][name]["test"]["point"][
            "f1"
        ]
        random = results["scenarios"]["leakage_random_80"]["models"][name]["test"]["point"]["f1"]
        lines.append(
            f"| {name} | {chrono:.6f} | {random:.6f} | {delta['f1']:+.6f} | {delta['pr_auc']:+.6f} |"
        )
    lines += [
        "",
        "## Offline time to detect",
        "",
        "Burst start to the first flagged containing window's END; "
        "closed-window availability proxy, not streaming latency. Medians/p95 condition on detection; "
        "missed bursts are shown explicitly.",
        "",
        "| Detector | Detected / eligible bursts | Median seconds | p95 seconds |",
        "|---|---:|---:|---:|",
    ]
    for name, item in primary.items():
        delay = item["time_to_detect"]["all"]
        median, p95 = delay["median_seconds_detected_only"], delay["p95_seconds_detected_only"]
        lines.append(
            f"| {name} | {delay['detected_bursts']} / {delay['eligible_bursts']} | "
            f"{median if median is not None else 'undefined'} | {p95 if p95 is not None else 'undefined'} |"
        )
    lines += [
        "",
        "Per-type metrics, uncertainty intervals, strict-label type holdouts and per-type delays "
        "are saved in `offline_metrics.json`. Window predictions and exact threshold settings are saved "
        "locally and logged to MLflow. No online or cloud deployment has been exercised.",
        "",
    ]
    (output_dir / "offline_report.md").write_text("\n".join(lines))
    charts = output_dir / "charts"
    charts.mkdir(parents=True, exist_ok=True)
    prediction_path = training["scenarios"]["chronological_any"]["predictions_file"]
    frame = pd.read_parquet(prediction_path)
    fig, ax = plt.subplots(figsize=(9, 6), constrained_layout=True)
    for name in primary:
        precision, recall, _ = precision_recall_curve(frame.label, frame[f"score_{name}"])
        ax.step(
            recall,
            precision,
            where="post",
            label=f"{name} (AP {primary[name]['test']['point']['pr_auc']:.3f})",
            linewidth=2 if name in ("ensemble", selection["best_baseline"]) else 1,
            alpha=0.85,
        )
    ax.axhline(frame.label.mean(), linestyle=":", color="black", label="Test prevalence")
    ax.set(
        xlabel="Recall",
        ylabel="Precision",
        title="Chronological test: precision–recall curves",
        xlim=(0, 1),
        ylim=(0, 1.03),
    )
    ax.legend(fontsize=8, loc="lower left")
    fig.savefig(charts / "precision_recall.png", dpi=160)
    plt.close(fig)
    names = list(primary)
    means = np.array([primary[name]["test"]["point"]["f1"] for name in names])
    lows = np.array([primary[name]["test"]["ci95"]["f1"]["low"] for name in names])
    highs = np.array([primary[name]["test"]["ci95"]["f1"]["high"] for name in names])
    fig, ax = plt.subplots(figsize=(9, 6), constrained_layout=True)
    ax.barh(names, means, color=["#167d9a" if name == "ensemble" else "#7796a3" for name in names])
    ax.errorbar(
        means,
        names,
        xerr=np.maximum(0, np.vstack([means - lows, highs - means])),
        fmt="none",
        color="black",
        capsize=3,
    )
    ax.set(
        xlabel="Anomaly-class F1 (95% block bootstrap CI)",
        title="Chronological offline test",
        xlim=(0, 1.03),
    )
    fig.savefig(charts / "metrics_by_model.png", dpi=160)
    plt.close(fig)
    x = np.arange(len(heldout_plot))
    fig, ax = plt.subplots(figsize=(9, 5), constrained_layout=True)
    ax.bar(x - 0.18, [row[1] for row in heldout_plot], 0.36, label="Ensemble", color="#167d9a")
    ax.bar(
        x + 0.18,
        [row[2] for row in heldout_plot],
        0.36,
        label="Validation-selected baseline",
        color="#c58138",
    )
    ax.set(
        xticks=x,
        xticklabels=[row[0] for row in heldout_plot],
        ylabel="Recall on pure held-out-type + normal controls",
        ylim=(0, 1.03),
        title="Novel anomaly detection; type absent from train AND validation",
    )
    ax.legend()
    fig.savefig(charts / "held_out_types.png", dpi=160)
    plt.close(fig)
    mlflow.set_tracking_uri(training["tracking_uri"])
    with mlflow.start_run(run_id=training["parent_run_id"]):
        mlflow.log_artifact(str(output_dir / "offline_report.md"))
        mlflow.log_artifacts(str(charts), "charts")
    print("\n".join(lines[:25]))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, default=Path("results"))
    render_report(parser.parse_args().output_dir)
