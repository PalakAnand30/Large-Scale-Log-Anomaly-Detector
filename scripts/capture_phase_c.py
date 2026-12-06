"""Capture actual local services with an isolated headless Chrome profile."""

import json
import subprocess
import tempfile
from pathlib import Path

import mlflow


def main():
    candidates = [
        json.loads(path.read_text())
        for path in Path("results/streaming").glob("primary-*/summary.json")
    ]
    primary = max(
        (item for item in candidates if item["passed"]),
        key=lambda item: item["manifest"]["start_epoch"],
    )
    mlflow.set_tracking_uri("http://127.0.0.1:5050")
    experiment_id = (
        mlflow.tracking.MlflowClient().get_run(primary["mlflow_run_id"]).info.experiment_id
    )
    chrome = "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"
    captures = [
        ("phase_c_dashboard.png", "http://127.0.0.1:8080/?run_id=" + primary["manifest"]["run_id"]),
        (
            "phase_c_mlflow.png",
            f"http://127.0.0.1:5050/#/experiments/{experiment_id}/runs/" + primary["mlflow_run_id"],
        ),
    ]
    for name, url in captures:
        with tempfile.TemporaryDirectory(prefix="log-anomaly-headless-") as profile:
            subprocess.run(
                [
                    chrome,
                    "--headless",
                    "--disable-gpu",
                    "--no-sandbox",
                    "--no-first-run",
                    "--no-default-browser-check",
                    "--disable-background-networking",
                    "--disable-sync",
                    "--hide-scrollbars",
                    "--window-size=1500,1100",
                    "--virtual-time-budget=8000",
                    "--user-data-dir=" + profile,
                    "--screenshot=" + str((Path("docs/images") / name).resolve()),
                    url,
                ],
                check=True,
                timeout=45,
                capture_output=True,
                text=True,
            )
    print("Captured primary dashboard and MLflow run screenshots with an isolated profile.")


if __name__ == "__main__":
    main()
