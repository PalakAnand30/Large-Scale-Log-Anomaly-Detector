"""Generate README/CV from saved results only; never fit, evaluate or contact MLflow."""

import argparse
import hashlib
import json
import re
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
INPUTS = (
    "results/dataset_metrics.json",
    "results/offline_metrics.json",
    "results/streaming_metrics.json",
    "results/manifests_validation.json",
    "results/publication_config.json",
    "results/earlier_streaming_metrics.json",
    "results/stream_prevalence_plan.json",
)
ML_NAMES = ("logistic_regression", "random_forest", "gbt", "ensemble")
DISPLAY_NAMES = {
    "logistic_regression": "Logistic Regression",
    "random_forest": "Random Forest",
    "gbt": "Gradient-Boosted Trees",
    "ensemble": "Soft-voting ensemble",
    "isolation_forest": "Isolation Forest",
    "rule_or": "Combined threshold rule",
    "rule_error_rate": "Error-rate threshold",
    "rule_p95_latency_ms": "Latency threshold",
    "rule_rare_template_rate": "Rare-template threshold",
    "rolling_zscore": "Rolling z-score",
    "error_spike": "Error spikes",
    "latency_spike": "Latency spikes",
    "rare_template_burst": "Rare-template bursts",
}


def display(name):
    return DISPLAY_NAMES.get(name, name.replace("_", " "))


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def read(root, name):
    return json.loads((root / name).read_text())


def capture_config(root=ROOT):
    """Save technical configuration separately from measured experiment results."""
    workflow = yaml.safe_load((root / ".github/workflows/ci.yml").read_text())
    compose = yaml.safe_load((root / "docker/docker-compose.yml").read_text())
    steps = workflow["jobs"]["checks"]["steps"]
    uv = next(step["with"]["version"] for step in steps if "setup-uv@" in step.get("uses", ""))
    return {
        "kind": "reproduction configuration, not measured results",
        "python": (root / ".python-version").read_text().strip(),
        "uv": uv,
        "ci_timeout_minutes": workflow["jobs"]["checks"]["timeout-minutes"],
        "dashboard_host_port": int(compose["services"]["dashboard"]["ports"][0].split(":")[-2]),
        "mlflow_host_port": int(compose["services"]["mlflow"]["ports"][0].split(":")[-2]),
        "license": "Apache-2.0",
        "source_sha256": {
            name: sha(root / name)
            for name in (
                ".python-version",
                ".github/workflows/ci.yml",
                "docker/docker-compose.yml",
                "LICENSE",
            )
        },
    }


def number(value, digits=3):
    return "undefined" if value is None else f"{value:.{digits}f}"


def cell(metrics, key):
    bounds = metrics["ci95"][key]
    return f"{number(metrics['point'][key])} [{number(bounds['low'])}, {number(bounds['high'])}]"


def table(headers, rows):
    return "\n".join(
        [
            "| " + " | ".join(headers) + " |",
            "|" + "|".join("---" for _ in headers) + "|",
            *("| " + " | ".join(map(str, row)) + " |" for row in rows),
        ]
    )


def baseline(models):
    return max(
        (name for name in models if name not in ML_NAMES),
        key=lambda name: models[name]["validation"]["f1"],
    )


def render(root=ROOT):
    a, o, s, manifests, config, earlier, plan = (read(root, name) for name in INPUTS)
    if o["smoke"] or not s["primary"]["passed"]:
        raise ValueError(
            "Publication requires full offline evidence and a passed measured primary stream"
        )
    if capture_config(root) != config:
        raise ValueError("Reproduction configuration changed; run publication --refresh-config")
    dataset = a["dataset"]
    if (
        o["dataset_sha256"] != dataset["sha256"]
        or s["model_manifest"]["dataset_sha256"] != dataset["sha256"]
    ):
        raise ValueError("Published offline data and served-model dataset identities disagree")
    scenarios = o["scenarios"]
    models = scenarios["chronological_any"]["models"]
    selection = o["selection"]
    best = selection["best_baseline"]
    p = s["primary"]
    types = dataset["generator_settings"]["anomaly_types"]
    rf_holdout = {
        kind: scenarios[f"held_out_{kind}_any"]["models"]["random_forest"]["per_anomaly_type"][
            kind
        ]["point"]["recall"]
        for kind in types
    }
    replay = p["batch_replay"]
    parity = (
        replay["passed"]
        and not any(replay["maximum_absolute_feature_differences"].values())
        and not any(replay["prediction_flag_differences"].values())
    )
    stable_run = next(
        run
        for run in s["load_tests"]
        if run["manifest"]["target_events_per_second"]
        == s["highest_tested_stable_events_per_second"]
    )
    headline = (
        f"- **Random Forest performed best on validation.** On the chronological test set, its F1 was "
        f"**{models['random_forest']['test']['point']['f1']:.3f}**, versus **{models[best]['test']['point']['f1']:.3f}** "
        f"for {display(best)} and **{models['rule_or']['test']['point']['f1']:.3f}** for the combined threshold rule.\n"
        f"- **Unfamiliar anomalies were mostly missed.** Random Forest recall was only "
        f"**{rf_holdout['latency_spike']:.3f}** for held-out latency spikes and "
        f"**{rf_holdout['rare_template_burst']:.3f}** for held-out rare-template bursts; the ensemble also had near-zero recall.\n"
        f"- **The live and batch paths {'matched exactly' if parity else 'did not match exactly'}.** "
        f"Replaying the same input produced **{sum(replay['prediction_flag_differences'].values())}** detector-flag differences. "
        f"The highest tested stable laptop load was **{s['highest_tested_stable_events_per_second']:.0f} events/s** "
        f"for **{stable_run['manifest']['duration_seconds']:.0f}s**; this is a short local test, not production capacity."
    )
    splits = scenarios["chronological_any"]["splits"]
    # Derive the actual purge gap from saved split boundaries, not a target constant.
    from datetime import datetime

    gap = min(
        (
            datetime.fromisoformat(splits[right]["window_start_min"])
            - datetime.fromisoformat(splits[left]["window_end_max"])
        ).total_seconds()
        for left, right in (("train", "validation"), ("validation", "test"))
    )
    method = (
        f"Seed **{dataset['seed']}**, **{dataset['event_count']:,}** events at "
        f"**{dataset['generator_settings']['events_per_second']:g} events/s**, yielding "
        f"**{dataset['number_of_windows']:,}** service windows. Windows last **{dataset['window_duration']}** "
        f"and slide every **{dataset['slide_duration']}**. Training/validation/test rows: "
        f"**{splits['train']['rows']:,} / {splits['validation']['rows']:,} / {splits['test']['rows']:,}**, "
        f"with an actual minimum **{gap:g}-second** gap between window intervals, before fitting. "
        f"Any-event positive windows: **{dataset['positive_rate']:.3%}** overall; "
        f"test **{models['ensemble']['test']['point']['positives']:,} / {splits['test']['rows']:,}**. "
        f"Labels and anomaly metadata are excluded from the **{len(dataset['feature_columns'])}** model features. "
        f"CIs use **{o['bootstrap']['replicates']:,}** replicates of **{o['bootstrap']['block_seconds']}-second** "
        f"blocks at **{o['bootstrap']['confidence_level']:.0%}** confidence."
    )
    offline = table(
        ["Detector", "Precision [CI]", "Recall [CI]", "F1 [CI]", "PR-AUC [CI]", "ROC-AUC [CI]"],
        [
            [
                display(name),
                *(
                    cell(item["test"], k)
                    for k in ("precision", "recall", "f1", "pr_auc", "roc_auc")
                ),
            ]
            for name, item in models.items()
        ],
    )
    select = (
        f"Validation F1: **{display(selection['best_ml_model'])} {selection['best_ml_validation_f1']:.3f}**, "
        f"**ensemble {selection['ensemble_validation_f1']:.3f}**, **{display(best)} {selection['baseline_validation_f1']:.3f}**. "
        f"The strict validation improvement policy registered **{display(selection['registered_model'])}** as "
        f"`{selection['registry_name']}@{selection['alias']}`. Local serving also imports the actual voting "
        "artifact as `log-anomaly-ensemble@evaluated`; neither alias is called production."
    )
    held_rows = []
    for kind in types:
        candidates = scenarios[f"held_out_{kind}_any"]["models"]
        for name in ("random_forest", "ensemble", baseline(candidates)):
            item = candidates[name]
            target = item["per_anomaly_type"][kind]
            held_rows.append(
                [
                    display(kind),
                    display(name),
                    cell(item["test"], "f1"),
                    cell(target, "recall"),
                    cell(target, "pr_auc"),
                ]
            )
    majority = scenarios["chronological_majority"]["models"]
    label_method = (
        "The primary label is anomalous if **any event** in a service/window is anomalous. "
        f"The stricter task uses **at least {dataset['majority_label_definition'].split('at least ')[1].split(' of')[0]}** "
        f"anomalous events, with positive-window prevalence **{dataset['majority_positive_rate']:.3%}**. "
        "Models and thresholds are refitted/retuned on the same chronological cohorts for this separate task."
    )
    delay_rows = []
    for name in ("random_forest", "ensemble", best, "rule_or"):
        d = models[name]["time_to_detect"]["all"]
        delay_rows.append(
            [
                display(name),
                f"{d['detected_bursts']} / {d['eligible_bursts']}",
                number(d["median_seconds_detected_only"], 1),
                number(d["p95_seconds_detected_only"], 1),
            ]
        )
    leakage = o["leakage_comparison"]
    overlap = leakage["temporal_overlap"]["leakage_random_80"]
    leak_method = (
        f"The old random split placed **{overlap['test_windows_overlapping_train']:,} / {overlap['test_windows']:,} "
        f"({overlap['fraction_test_windows_overlapping_train']:.3%})** test windows in temporal overlap with training. "
        f"Controls use matched train fractions and fixed **{read(root, 'results/training_runs.json')['scenarios']['leakage_random_80']['models']['ensemble']['threshold']:g}** "
        "thresholds. Different test composition makes this a diagnostic, not a causal inflation estimate. "
        "Positive deltas favor random splitting; negative deltas do not. Inflation was not uniform."
    )
    leak_rows = []
    for name, delta in leakage["delta_random_minus_chronological"].items():
        leak_rows.append(
            [
                display(name),
                number(
                    scenarios["leakage_chronological_80"]["models"][name]["test"]["point"]["f1"]
                ),
                number(scenarios["leakage_random_80"]["models"][name]["test"]["point"]["f1"]),
                f"{delta['f1']:+.3f}",
                f"{delta['pr_auc']:+.3f}",
            ]
        )
    manifest = p["manifest"]
    stream_method = (
        f"Primary seed **{manifest['seed']}**, target **{manifest['target_events_per_second']:g} events/s** "
        f"for **{manifest['duration_seconds']:g} seconds**: **{p['input_events']:,}** acknowledged/consumed events "
        f"and **{p['received_unique_windows']} / {p['expected_windows']}** finalized windows. "
        f"Missing windows: **{p['missing_windows']}**; truth/count mismatches: **{p['ground_truth_window_mismatches']}**; "
        f"duplicate result messages: **{p['duplicate_result_messages']}**. Achieved offered rate "
        f"**{p['achieved_offered_events_per_second']:.0f} events/s**; steady offset-based source processing "
        f"**{p['lag']['steady_input_processing_events_per_second']:.0f} events/s**."
    )
    stream_rows, stream_delays = [], []
    for name, item in p["detectors"].items():
        metrics = item["window_metrics_observed_only"]
        stream_rows.append(
            [
                display(name),
                *(number(metrics[k]) for k in ("precision", "recall", "f1")),
                number(models[name]["test"]["point"]["f1"]),
            ]
        )
        stream_delays.append(
            [
                display(name),
                f"{item['detected_bursts']} / {item['eligible_bursts']}",
                number(item["median_time_to_detect_seconds_detected_only"], 1),
                number(item["p95_time_to_detect_seconds_detected_only"], 1),
            ]
        )
    always = s["always_positive_reference"]
    stream_rows.append(
        [
            "Always positive (reference)",
            *(number(always[k]) for k in ("precision", "recall", "f1")),
            "—",
        ]
    )
    warning = (
        f"**Class balance:** **{p['positive_window_rate']:.3%}** of primary windows were positive. "
        f"Always-positive precision/recall/F1 is **{always['precision']:.3f} / {always['recall']:.3f} / {always['f1']:.3f}**, "
        "shown alongside the detectors rather than treated as detection skill. No live retuning was performed."
    )
    old = earlier["primary"]
    earlier_rows = [
        [
            display(name),
            *(
                number(item["window_metrics_observed_only"][k])
                for k in ("precision", "recall", "f1")
            ),
        ]
        for name, item in old["detectors"].items()
    ]
    earlier_rows.append(
        [
            "Always positive (reference)",
            *(
                number(earlier["always_positive_reference"][k])
                for k in ("precision", "recall", "f1")
            ),
        ]
    )
    comparison = (
        f"The earlier capture used burst-start probability **{old['manifest']['anomaly_probability_per_normal_state_event']:.3g}** "
        f"and had **{old['positive_window_rate']:.3%}** positive windows. Its high Isolation Forest F1 "
        f"(**{old['detectors']['isolation_forest']['window_metrics_observed_only']['f1']:.3f}**) nearly matched "
        f"always-positive (**{earlier['always_positive_reference']['f1']:.3f}**). "
        "[Earlier metrics](results/earlier_streaming_metrics.json) and its raw capture remain preserved.\n\n"
        + table(["Earlier run detector", "Precision", "Recall", "F1"], earlier_rows)
        + f"\n\nFor the new primary, the pre-run [renewal-model calculation](results/stream_prevalence_plan.json) "
        f"chose probability **{plan['chosen_anomaly_probability']:.3e}** to target the offline test's "
        f"**{plan['target_positive_window_rate']:.3%}** positive-window rate. Expected full-window prevalence "
        f"was **{plan['expected_full_window_positive_rate']:.3%}**; the measured rate is **{p['positive_window_rate']:.3%}**. "
        "The expectation assumes a stationary burst process and full windows; a finite seed, initial normal state "
        "and boundary windows can differ. The probability was chosen before the one new live run, without "
        "outcome-based reselection. Seed, rate, duration, models and thresholds stayed fixed."
    )
    latency = p["event_to_first_final_result_latency"]
    replay = p["batch_replay"]
    latency_text = (
        f"Event timestamp → earliest finalized containing result at Kafka broker LogAppendTime: "
        f"**p50 {latency['p50_seconds']:.1f}s; p95 {latency['p95_seconds']:.1f}s**, covering "
        f"**{latency['events_with_result']:,} / {p['input_events']:,}** events. This includes window, watermark, "
        f"trigger and processing waits, not model-only inference. Trigger **{manifest['trigger_seconds']}s**, "
        f"watermark **{manifest['watermark_seconds']}s**, admission cap **{manifest['max_offsets_per_trigger']:,} offsets/trigger**. "
        f"Exact captured-input batch replay matched **{replay['batch_windows']}** windows, with maximum feature "
        f"difference **{max(replay['maximum_absolute_feature_differences'].values()):g}** and "
        f"**{sum(replay['prediction_flag_differences'].values())}** detector flag differences."
    )
    load_rows = [
        [
            f"{run['manifest']['target_events_per_second']:g}",
            f"{run['manifest']['duration_seconds']:g}",
            number(run["lag"]["steady_input_processing_events_per_second"], 0),
            number(run["lag"]["lag_minimum_envelope_slope_events_per_second"], 0),
            str(run["lag"]["stable"]),
        ]
        for run in s["load_tests"]
    ]
    stable = next(
        run
        for run in s["load_tests"]
        if run["manifest"]["target_events_per_second"]
        == s["highest_tested_stable_events_per_second"]
    )
    load_scope = (
        f"Highest **tested stable** target: **{s['highest_tested_stable_events_per_second']:g} events/s for "
        f"{stable['manifest']['duration_seconds']:g}s**, on the stated laptop/configuration. "
        f"The highest stage grew lag and then drained fully. Stability criterion: {p['lag']['criterion']}; "
        f"warm-up excluded: **{p['lag']['warmup_seconds_excluded']}s**. These short admission-limited stages "
        "are not an exact hardware maximum or production capacity."
    )
    env = s["docker_environment"]
    resource_rows = []
    for c in env["containers"]:
        name = c["name"].removeprefix("/log-anomaly-")
        if name.startswith("runner-run-"):
            name = "runner"
        else:
            name = name.removesuffix("-1")
        resource_rows.append(
            [name, f"{c['memory_limit_bytes'] / 2**30:g}", f"{c['cpu_limit_nanocpus'] / 1e9:g}"]
        )
    resources = (
        f"Measured host: **{env['host_cpu']}**, **{env['host_memory_bytes'] / 2**30:g} GiB** RAM; "
        f"Docker VM allocation **{env['docker']['MemTotal'] / 2**30:.3f} GiB**. "
        f"Spark driver/executor heap settings **{read(root, 'results/training_runs.json')['spark_config']['driver_memory']} / "
        f"{read(root, 'results/training_runs.json')['spark_config']['executor_memory']}**, "
        f"master **{read(root, 'results/training_runs.json')['spark_config']['master']}**. Container limits:\n\n"
        + table(["Container", "Memory limit GiB", "CPU limit"], resource_rows)
        + f"\n\nMaximum sampled total container working set **{s['sampled_resources']['maximum_sampled_total_container_memory_bytes'] / 2**30:.3f} GiB** "
        f"across **{s['sampled_resources']['samples']}** samples; not instantaneous peak or whole-host usage."
    )
    commands = (
        f"Prerequisites: **uv {config['uv']}** on PATH; Docker Desktop for streaming. `make setup` "
        f"installs the locked environment with project-local **Python {config['python']}** and Java. "
        "For checked-in summaries, no Kafka, model artifacts or cloud account is needed.\n\n"
        "```bash\nmake setup\nmake report\nmake reports-check\nmake lint\nmake test\n```\n\n"
        "Helm-dependent tests require the separate validator setup below; they skip explicitly "
        "when those binaries are absent. For a complete new local offline experiment:\n\n"
        "```bash\nmake data\nmake train\nmake evaluate\n```\n\n"
        f"Default data settings reproduce seed **{dataset['seed']}**, **{dataset['event_count']:,}** events and "
        f"anomaly probability **{dataset['anomaly_probability']:g}**. After streaming startup, dashboard "
        f"`http://localhost:{config['dashboard_host_port']}` and MLflow `http://localhost:{config['mlflow_host_port']}` "
        "are bound to loopback."
    )
    ci = (
        "Install the pinned Helm and kubeconform binaries into ignored `.tools/bin` and validate offline:\n\n"
        "```bash\nbash scripts/local_env.sh python -m scripts.setup_manifest_tools\nmake validate-manifests\nmake ci-smoke\n```\n\n"
        f"Saved validation passed **{len(manifests['profiles'])}** Helm lint/template profiles and "
        f"**{manifests['total_validated_documents']}** Kubernetes documents (profile repeats count separately), "
        "plus the separate eksctl configuration schema. [Scope and pins](docs/manifest-validation.md). "
        f"[CI](.github/workflows/ci.yml) has a **{config['ci_timeout_minutes']}-minute** job timeout. "
        "This bounds execution; it is not a measured hosted-run duration."
    )
    values = {
        "HEADLINE": headline,
        "DATASET_AND_METHOD": method,
        "OFFLINE_TABLE": offline,
        "SELECTION": select,
        "HELDOUT_TABLE": table(
            [
                "Held-out type",
                "Detector",
                "Overall F1 [CI]",
                "Target recall [CI]",
                "Target PR-AUC [CI]",
            ],
            held_rows,
        ),
        "LABEL_METHOD": label_method,
        "MAJORITY_TABLE": table(
            ["Detector", "Majority-label F1 [CI]", "Majority-label PR-AUC [CI]"],
            [
                [display(name), cell(item["test"], "f1"), cell(item["test"], "pr_auc")]
                for name, item in majority.items()
            ],
        ),
        "OFFLINE_DELAY_TABLE": table(
            ["Detector", "Detected / eligible bursts", "Median delay s", "p95 delay s"], delay_rows
        ),
        "LEAKAGE_METHOD": leak_method,
        "LEAKAGE_TABLE": table(
            ["Model", "Chronological F1", "Random-split F1", "F1 delta", "PR-AUC delta"], leak_rows
        ),
        "STREAM_METHOD": stream_method,
        "STREAM_TABLE": table(
            ["Detector", "Online precision", "Online recall", "Online F1", "Offline F1"],
            stream_rows,
        ),
        "PREVALENCE_WARNING": warning,
        "EARLIER_COMPARISON": comparison,
        "STREAM_DELAY_TABLE": table(
            ["Detector", "Detected / observed bursts", "Median delay s", "p95 delay s"],
            stream_delays,
        ),
        "LATENCY_AND_REPLAY": latency_text,
        "LOAD_TABLE": table(
            [
                "Target events/s",
                "Duration s",
                "Source processing events/s",
                "Lag envelope growth events/s",
                "Stable",
            ],
            load_rows,
        ),
        "LOAD_SCOPE": load_scope,
        "RESOURCES": resources,
        "SETUP_AND_COMMANDS": commands,
        "MANIFEST_AND_CI": ci,
        "LICENSE": config["license"],
    }
    template = (root / "docs/README.template.md").read_text()
    for key, value in values.items():
        template = template.replace("{{" + key + "}}", value)
    if re.search(r"\{\{[A-Z_]+\}\}", template):
        raise ValueError("Unexpanded publication placeholder")
    cv = (
        "# CV bullets\n\nGenerated from saved results. Synthetic logs and local laptop measurements; no AWS deployment.\n\n"
        f"- Built a Kafka, Spark, MLflow and Flask log anomaly detector using {dataset['event_count']:,} synthetic events. "
        f"Random Forest achieved F1 {models['random_forest']['test']['point']['f1']:.3f} on a chronological test set, "
        f"compared with {models[best]['test']['point']['f1']:.3f} for {display(best)} and "
        f"{models['rule_or']['test']['point']['f1']:.3f} for a combined threshold rule; documented near-zero recall on unfamiliar latency and rare-template anomalies.\n"
        f"- Verified exact batch and streaming feature and prediction agreement on {p['input_events']:,} live synthetic events "
        f"and {p['received_unique_windows']} windows. Measured end-to-end latency of {latency['p50_seconds']:.1f}s at the median "
        f"and {latency['p95_seconds']:.1f}s at the 95th percentile, including window and watermark waits.\n"
        f"- Tested a stable target of {s['highest_tested_stable_events_per_second']:.0f} events/s for "
        f"{stable['manifest']['duration_seconds']:.0f}s on a local {env['host_cpu']} laptop, with growing lag at "
        f"{max(run['manifest']['target_events_per_second'] for run in s['load_tests']):.0f} events/s. "
        "Validated Kubernetes manifests locally without claiming a cloud deployment or production capacity.\n"
    )
    provenance = {
        "inputs": {
            name: sha(root / name)
            for name in (*INPUTS, "results/training_runs.json", "docs/README.template.md")
        },
        "sections": {
            "headline/offline/held-out/labels/leakage/delays": "results/offline_metrics.json#/scenarios and /selection, /bootstrap, /leakage_comparison",
            "dataset/window/feature/label settings": "results/dataset_metrics.json#/dataset",
            "streaming/latency/replay/load/resources": "results/streaming_metrics.json#/primary, /load_tests, /sampled_resources, /docker_environment",
            "earlier live comparison": "results/earlier_streaming_metrics.json#/primary, /always_positive_reference",
            "pre-run expected prevalence and chosen probability": "results/stream_prevalence_plan.json",
            "manifest counts": "results/manifests_validation.json#/profiles, /total_validated_documents",
            "Spark/diagnostic threshold": "results/training_runs.json#/spark_config, /scenarios/leakage_random_80/models/ensemble/threshold",
            "technical reproduction settings": "results/publication_config.json (configuration, not measurements)",
        },
        "generator_sha256": sha(root / "scripts/publication.py"),
        "outputs": {
            "README.md": hashlib.sha256(template.encode()).hexdigest(),
            "results/cv_bullets.md": hashlib.sha256(cv.encode()).hexdigest(),
        },
        "smoke_results_used_for_headlines": False,
    }
    return {
        "README.md": template,
        "results/cv_bullets.md": cv,
        "results/publication_provenance.json": json.dumps(provenance, indent=2) + "\n",
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true")
    parser.add_argument("--refresh-config", action="store_true")
    args = parser.parse_args()
    if args.refresh_config:
        if args.check:
            parser.error("--refresh-config cannot be combined with --check")
        (ROOT / "results/publication_config.json").write_text(
            json.dumps(capture_config(), indent=2) + "\n"
        )
    for name, contents in render().items():
        path = ROOT / name
        if args.check:
            if not path.exists() or path.read_text() != contents:
                raise SystemExit(f"Stale generated file: {name}")
        else:
            path.write_text(contents)
    print(
        "Publication files match saved evidence."
        if args.check
        else "Generated README, CV bullets and source provenance."
    )


if __name__ == "__main__":
    main()
