"""Attach measured reports and evidence to the existing local MLflow run."""

import json

import mlflow


def main():
    from pathlib import Path

    result = json.loads(Path("results/streaming_metrics.json").read_text())
    primary = result["primary"]
    run_id = primary["mlflow_run_id"]
    records = Path("results/streaming") / primary["manifest"]["run_id"] / "results.jsonl"
    with records.open() as handle:
        bootstrap_run_id = json.loads(handle.readline())["model_bootstrap_run_id"]
    mlflow.set_tracking_uri("http://127.0.0.1:5050")
    client = mlflow.tracking.MlflowClient()
    client.set_tag(run_id, "model_bootstrap_run_id", bootstrap_run_id)
    client.set_tag(
        run_id,
        "mlflow.note.content",
        'Frozen Phase B Random Forest and ensemble; thresholds were chosen on offline validation. '
        f"Model bootstrap run: {bootstrap_run_id}. "
        f"This capture has {primary['positive_window_rate']:.2%} positive windows; an always-positive "
        f"reference has F1 {result['always_positive_reference']['f1']:.6f}. "
        'Read the report before interpreting accuracy or laptop throughput as general production performance.',
    )
    for name in (
        "streaming_metrics.json",
        "streaming_report.md",
        "serving_manifest.json",
        "docker_environment.json",
        "unit_tests.xml",
        "streaming_validation.json",
    ):
        path = Path("results") / name
        if path.exists():
            client.log_artifact(run_id, str(path), "streaming_report")
    for name in ("streaming_latency.png", "streaming_load_lag.png"):
        client.log_artifact(run_id, "results/charts/" + name, "streaming_report/charts")
    for name in ("primary_dashboard.png", "primary_mlflow.png"):
        client.log_artifact(run_id, "docs/images/" + name, "streaming_report/screenshots")
    print("Logged final measured reports/charts/screenshots to the existing local primary run.")


if __name__ == "__main__":
    main()
