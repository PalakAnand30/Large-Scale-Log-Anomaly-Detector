"""Generate local streaming comparisons and charts only from saved run evidence."""

import hashlib
import json
import re
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

from streaming_inference.common import epoch, window_key, write_json
from streaming_inference.experiment import containing_keys
from training.metrics import point_metrics


def mapped_path(value):
    path = Path(value)
    return Path("results/streaming") / path.relative_to("/evidence")


def byte_value(value):
    match = re.fullmatch(r"([0-9.]+)\s*([KMGT]?i?B)", value.strip())
    if match is None:
        raise ValueError(f"Unrecognized Docker memory value: {value}")
    unit = match.group(2)
    powers = {"B": 0, "KB": 1, "MB": 2, "GB": 3, "TB": 4, "KiB": 1, "MiB": 2, "GiB": 3, "TiB": 4}
    return float(match.group(1)) * (1024 if "i" in unit else 1000) ** powers[unit]


def render_report():
    directory = Path("results/streaming")
    all_runs, attempts = [], []
    for path in sorted(directory.glob("*/manifest.json")):
        manifest = json.loads(path.read_text())
        summary = path.with_name("summary.json")
        if summary.exists():
            run = json.loads(summary.read_text())
            all_runs.append(run)
            attempts.append(
                {"run_id": manifest["run_id"], "passed": run["passed"], "mode": manifest["mode"]}
            )
        else:
            attempts.append(
                {
                    "run_id": manifest["run_id"],
                    "mode": manifest["mode"],
                    "passed": False,
                    "status": "aborted or failed before summary; raw attempt retained locally",
                }
            )
    primaries = [run for run in all_runs if run["manifest"]["mode"] == "primary" and run["passed"]]
    if not primaries:
        raise ValueError("No completed primary measurement; refusing to generate a headline")
    primary = max(primaries, key=lambda run: run["manifest"]["start_epoch"])
    records_path = mapped_path(primary["evidence_files"]["results.jsonl"]["path"])
    with records_path.open() as handle:
        first_record = json.loads(handle.readline())
    loads = [run for run in all_runs if run["manifest"]["mode"] == "load"]
    smoke = [run for run in all_runs if run["manifest"]["mode"] == "smoke" and run["passed"]]
    stable = [run for run in loads if run["passed"] and run["lag"]["stable"]]
    highest = max((run["manifest"]["target_events_per_second"] for run in stable), default=None)
    offline = json.loads(Path("results/offline_metrics.json").read_text())
    environment_path = Path("results/docker_environment.json")
    environment = json.loads(environment_path.read_text()) if environment_path.exists() else None
    resource_path = directory / "resources.jsonl"
    resource_samples = (
        [json.loads(line) for line in resource_path.read_text().splitlines()]
        if resource_path.exists()
        else []
    )
    total_memories = [
        sum(byte_value(row["MemUsage"].split("/")[0]) for row in sample["containers"])
        for sample in resource_samples
    ]
    normal_count = (
        primary["expected_windows"]
        - primary["detectors"]["random_forest"]["window_metrics_observed_only"]["positives"]
    )
    positive_count = primary["expected_windows"] - normal_count
    constant_labels = [1] * positive_count + [0] * normal_count
    always_positive = point_metrics(
        constant_labels, [1.0] * len(constant_labels), [True] * len(constant_labels)
    )
    output = {
        "schema_version": 1,
        "always_positive_reference": always_positive,
        "primary": primary,
        "earlier_primary_runs": [
            run for run in primaries if run["manifest"]["run_id"] != primary["manifest"]["run_id"]
        ],
        "prevalence_plan": json.loads(Path("results/stream_prevalence_plan.json").read_text())
        if Path("results/stream_prevalence_plan.json").exists()
        else None,
        "load_tests": loads,
        "smoke_checks": smoke,
        "attempts": attempts,
        "highest_tested_stable_events_per_second": highest,
        "load_claim_scope": "Highest tested stable rate for the stated local stack/configuration and short duration; not an exact maximum or production capacity",
        "offline_comparison": {
            name: offline["scenarios"]["chronological_any"]["models"][name]["test"]
            for name in primary["detectors"]
        },
        "docker_environment": environment,
        "sampled_resources": {
            "samples": len(resource_samples),
            "maximum_sampled_total_container_memory_bytes": max(total_memories)
            if total_memories
            else None,
            "sampling_interval_seconds_approximately": 12,
            "definition": "Docker stats working-set samples, not an instantaneous peak or whole-host memory",
        },
        "model_manifest": json.loads(Path("results/serving_manifest.json").read_text()),
        "provenance": {
            str(path): hashlib.sha256(path.read_bytes()).hexdigest()
            for path in [
                Path("uv.lock"),
                Path("docker/docker-compose.yml"),
                Path("docker/Dockerfile.runtime"),
                Path("docker/requirements.lock"),
                *sorted(Path("streaming_inference").glob("*.py")),
                Path("feature_engineering/features.py"),
                Path("dashboard/app.py"),
            ]
        },
    }
    write_json("results/streaming_metrics.json", output)
    latency = primary["event_to_first_final_result_latency"]
    lines = [
        "# Measured local streaming results",
        "",
        "Generated from saved producer, acknowledgement, broker-timestamped result, Spark progress and lag evidence.",
        "",
        f"Primary run: seed **{primary['manifest']['seed']}**, **{primary['input_events']:,} events** at a target "
        f"**{primary['manifest']['target_events_per_second']:g} events/s** for "
        f"**{primary['manifest']['duration_seconds']:g} seconds**. "
        f"Achieved offered rate: **{primary['achieved_offered_events_per_second']:.3f} events/s**.",
        "",
        f"Acknowledged/confirmed consumed: **{primary['kafka_acknowledged_events']:,}/"
        f"{primary['input_events_confirmed_consumed_by_source_offsets']:,}**. "
        f"Unique finalized windows: **{primary['received_unique_windows']}/{primary['expected_windows']}**; "
        f"missing: **{primary['missing_windows']}**; truth/count mismatches: **{primary['ground_truth_window_mismatches']}**; "
        f"duplicate result messages: **{primary['duplicate_result_messages']}**.",
        "",
        f"Measured steady input processing: **{primary['lag']['steady_input_processing_events_per_second']:.3f} events/s** "
        "from completed source-offset progression over wall time, not rows divided by CPU processing duration.",
        "",
        "| Detector | Online precision | Online recall | Online F1 | Offline test F1 |",
        "|---|---:|---:|---:|---:|",
    ]
    for name, detector in primary["detectors"].items():
        metric = detector["window_metrics_observed_only"]
        reference = output["offline_comparison"][name]["point"]
        lines.append(
            f"| {name} | {metric['precision']:.6f} | {metric['recall']:.6f} | {metric['f1']:.6f} | {reference['f1']:.6f} |"
        )
    lines.append(
        f"| always positive (sanity reference) | {always_positive['precision']:.6f} | "
        f"{always_positive['recall']:.6f} | {always_positive['f1']:.6f} | — |"
    )
    lines += [
        "",
        f"An always-positive detector would have F1 **{always_positive['f1']:.6f}** on this capture. "
        "Compare that reference with every detector before interpreting a score as detection skill. "
        "This is a post-measurement sanity calculation, not a retuned detector or a selection change.",
        "",
        f"Online positive-window rate: **{primary['positive_window_rate']:.6%}**. "
        'The offline data used a different seed and a lower event rate. Burst duration is still measured in events, '
        'so at the higher live rate bursts are shorter and feature/window distributions change. '
        'These tables compare different synthetic distributions, not repeated samples of an identical task.',
        f"The primary burst-start probability is **{primary['manifest']['anomaly_probability_per_normal_state_event']:.6g}** per normal-state event. "
        "Its pre-run expectation and assumptions are saved in `results/stream_prevalence_plan.json`. "
        "The earlier high-prevalence capture is retained in `results/earlier_streaming_metrics.json` "
        "and in `earlier_primary_runs`; it is not the current primary.",
        "",
        "## Latency and detection delay",
        "",
        f"Event timestamp → broker LogAppendTime of its first finalized containing window: "
        f"**p50 {latency['p50_seconds']:.3f}s; p95 {latency['p95_seconds']:.3f}s**. "
        f"Coverage: **{latency['events_with_result']:,}/{primary['input_events']:,} events**.",
        "",
        "This includes producer/Kafka time, window closure, a 5-second event-time watermark, "
        "the 10-second trigger schedule and model/sink processing. It is not per-request inference latency. "
        "The producer, Kafka broker, Spark and collector share the Docker VM clock. "
        "After production, a separate heartbeat service advances real event time to finalize tail windows; "
        "heartbeats are excluded from scores, accuracy and primary throughput counts.",
        "",
        "| Detector | Detected / injected bursts | Median detection seconds (detected only) | p95 detection seconds (detected only) |",
        "|---|---:|---:|---:|",
    ]
    for name, item in primary["detectors"].items():
        median, p95 = (
            item["median_time_to_detect_seconds_detected_only"],
            item["p95_time_to_detect_seconds_detected_only"],
        )
        lines.append(
            f"| {name} | {item['detected_bursts']} / {item['eligible_bursts']} | "
            f"{f'{median:.3f}' if median is not None else 'undefined'} | {f'{p95:.3f}' if p95 is not None else 'undefined'} |"
        )
    replay = primary["batch_replay"]
    lines += [
        "",
        "## Batch replay of the exact live input",
        "",
        f"Passed: **{replay['passed']}**. Batch windows: **{replay['batch_windows']}**. "
        f"Missing/extra online windows: **{replay['missing_online_windows']}/{replay['extra_online_windows']}**.",
        f"Maximum feature differences: `{replay['maximum_absolute_feature_differences']}`.",
        f"Prediction flag differences: `{replay['prediction_flag_differences']}`.",
        "",
        "The models and validation-selected thresholds were frozen from the original offline evaluation. No online tuning or retraining was performed.",
        "",
        "## Short local load tests",
        "",
        "Each stage excludes its initial warm-up from the lag trend. Spark source lag is broker log-end offset "
        "minus the checkpointed source end offset, summed over partitions. Minimum lag per trigger bucket "
        "reduces normal microbatch sawtooth effects. Stable means achieved offered rate is at least 95% "
        "of target and the lag minimum-envelope slope is no more than 5% of target. This tolerance and "
        "criterion were set before the load stages.",
        "",
        "| Target events/s | Seconds | Offered events/s | Steady source processing events/s | Lag envelope growth events/s | Stable |",
        "|---:|---:|---:|---:|---:|---|",
    ]
    for run in sorted(loads, key=lambda item: item["manifest"]["target_events_per_second"]):
        lag = run["lag"]
        processing = lag.get("steady_input_processing_events_per_second")
        slope = lag.get("lag_minimum_envelope_slope_events_per_second")
        lines.append(
            f"| {run['manifest']['target_events_per_second']:g} | {run['manifest']['duration_seconds']:g} | "
            f"{run['achieved_offered_events_per_second']:.3f} | {f'{processing:.3f}' if processing is not None else 'undefined'} | "
            f"{f'{slope:.3f}' if slope is not None else 'undefined'} | {lag['stable']} |"
        )
    lines += [
        "",
        f"Highest tested stable rate: **{highest:g} events/s**."
        if highest is not None
        else "No tested load stage met the stability criterion.",
        "This is a short laptop result for the stated setup, not an exact maximum or a production claim. "
        "The configured maximum is 20,000 source offsets per 10-second trigger; this admission cap is part of the measured setup.",
        "",
        "## Resources and evidence",
        "",
        "Spark local[2], 1 GiB driver/executor configuration, 2 GiB container limit; Kafka 1 GiB "
        "(512 MiB Java heap); MLflow 768 MiB; dashboard 256 MiB; measurement runner 1.5 GiB. "
        "All used base images are digest-pinned and run as linux/arm64. "
        "Source, dependencies, image IDs, Docker allocation and resource samples are recorded in the JSON evidence.",
        f"Maximum sampled total container memory: **{max(total_memories)/1024**3:.3f} GiB** across "
        f"**{len(resource_samples)} samples**."
        if total_memories
        else "No resource samples were recorded.",
        "",
        f"Automated successful smoke checks: **{len(smoke)}**. "
        "Early failed/aborted probe attempts remain listed in the JSON evidence; they are not headline runs.",
        f"MLflow primary run: `{primary['mlflow_run_id']}`. Model bootstrap run: "
        f"`{first_record['model_bootstrap_run_id']}`.",
        "",
        "Screenshots are saved in `docs/images/`. Raw evidence is retained locally under ignored "
        "`results/streaming/` and the primary evidence is also logged to the local MLflow server. "
        "No AWS resources, remote cluster or cloud deployment was used.",
        "",
    ]
    Path("results/streaming_report.md").write_text("\n".join(lines))
    records = {}
    with records_path.open() as handle:
        for line in handle:
            row = json.loads(line)
            records.setdefault(window_key(row), row)
    latencies = []
    with mapped_path(primary["evidence_files"]["produced.jsonl"]["path"]).open() as handle:
        for line in handle:
            event = json.loads(line)
            arrivals = [
                records[key]["_topic_append_epoch"]
                for key in containing_keys(event)
                if key in records
            ]
            latencies.append(min(arrivals) - epoch(event["timestamp"]))
    charts = Path("results/charts")
    fig, ax = plt.subplots(figsize=(8, 5), constrained_layout=True)
    ax.hist(latencies, bins=30, color="#167d9a", edgecolor="white")
    ax.axvline(latency["p50_seconds"], color="#b66d27", label=f"p50 {latency['p50_seconds']:.2f}s")
    ax.axvline(latency["p95_seconds"], color="#b12843", label=f"p95 {latency['p95_seconds']:.2f}s")
    ax.set(
        xlabel="Event → first finalized result broker append (seconds)",
        ylabel="Events",
        title="Measured local end-to-end latency",
    )
    ax.legend()
    fig.savefig(charts / "streaming_latency.png", dpi=160)
    plt.close(fig)
    if loads:
        fig, ax = plt.subplots(figsize=(9, 5), constrained_layout=True)
        for run in sorted(loads, key=lambda item: item["manifest"]["target_events_per_second"]):
            samples = [
                json.loads(line)
                for line in mapped_path(run["evidence_files"]["lag.jsonl"]["path"])
                .read_text()
                .splitlines()
            ]
            samples = [
                row
                for row in samples
                if row["at_epoch"]
                <= run["manifest"]["start_epoch"] + run["observed_production_seconds"]
            ]
            ax.plot(
                [row["at_epoch"] - run["manifest"]["start_epoch"] for row in samples],
                [row["lag_events"] for row in samples],
                label=f"{run['manifest']['target_events_per_second']:g} events/s",
            )
        ax.set(
            xlabel="Seconds since production started",
            ylabel="Unconsumed Kafka records",
            title="Short local load tests: Spark source lag",
        )
        ax.legend()
        fig.savefig(charts / "streaming_load_lag.png", dpi=160)
        plt.close(fig)
    print("\n".join(lines[:25]))
    return output


if __name__ == "__main__":
    render_report()
