"""Generate README/CV from saved results only; never fit, evaluate or contact MLflow."""

import argparse
import hashlib
import json
import re
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
INPUTS = (
    "results/phase_a_metrics.json",
    "results/offline_metrics.json",
    "results/streaming_metrics.json",
    "results/manifests_validation.json",
    "results/publication_config.json",
)
ML_NAMES = ("logistic_regression", "random_forest", "gbt", "ensemble")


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
        "source_sha256": {
            name: sha(root / name)
            for name in (".python-version", ".github/workflows/ci.yml", "docker/docker-compose.yml")
        },
    }


def number(value, digits=6):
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
    a, o, s, manifests, config = (read(root, name) for name in INPUTS)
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
    held_recall = {
        kind: scenarios[f"held_out_{kind}_any"]["models"]["ensemble"]["per_anomaly_type"][kind][
            "point"
        ]["recall"]
        for kind in types
    }
    headline = (
        f"**Chronological offline test:** ensemble F1 **{models['ensemble']['test']['point']['f1']:.6f}** "
        f"versus **{models[best]['test']['point']['f1']:.6f}** for **{best}**, the strongest baseline "
        f"selected on validation (combined static OR rule: **{models['rule_or']['test']['point']['f1']:.6f}**). "
        f"The validation-selected random forest scored **{models['random_forest']['test']['point']['f1']:.6f}**. "
        f"With each type excluded from training and validation, ensemble target-only recall fell to "
        f"**{held_recall['latency_spike']:.6f}** for latency and **{held_recall['rare_template_burst']:.6f}** "
        "for rare-template bursts. Strong familiar-type scores do not establish novel-anomaly detection."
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
        f"Any-event positive windows: **{dataset['positive_rate']:.6%}** overall; "
        f"test **{models['ensemble']['test']['point']['positives']:,} / {splits['test']['rows']:,}**. "
        f"Labels and anomaly metadata are excluded from the **{len(dataset['feature_columns'])}** model features. "
        f"CIs use **{o['bootstrap']['replicates']:,}** replicates of **{o['bootstrap']['block_seconds']}-second** "
        f"blocks at **{o['bootstrap']['confidence_level']:.0%}** confidence."
    )
    offline = table(
        ["Detector", "Precision [CI]", "Recall [CI]", "F1 [CI]", "PR-AUC [CI]", "ROC-AUC [CI]"],
        [
            [
                name,
                *(
                    cell(item["test"], k)
                    for k in ("precision", "recall", "f1", "pr_auc", "roc_auc")
                ),
            ]
            for name, item in models.items()
        ],
    )
    select = (
        f"Validation F1: **{selection['best_ml_model']} {selection['best_ml_validation_f1']:.6f}**, "
        f"**ensemble {selection['ensemble_validation_f1']:.6f}**, **{best} {selection['baseline_validation_f1']:.6f}**. "
        f"The strict validation improvement policy registered **{selection['registered_model']}** as "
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
                    kind,
                    name,
                    cell(item["test"], "f1"),
                    cell(target, "recall"),
                    cell(target, "pr_auc"),
                ]
            )
    majority = scenarios["chronological_majority"]["models"]
    label_method = (
        "The primary label is anomalous if **any event** in a service/window is anomalous. "
        f"The stricter task uses **at least {dataset['majority_label_definition'].split('at least ')[1].split(' of')[0]}** "
        f"anomalous events, with positive-window prevalence **{dataset['majority_positive_rate']:.6%}**. "
        "Models and thresholds are refitted/retuned on the same chronological cohorts for this separate task."
    )
    delay_rows = []
    for name in ("random_forest", "ensemble", best, "rule_or"):
        d = models[name]["time_to_detect"]["all"]
        delay_rows.append(
            [
                name,
                f"{d['detected_bursts']} / {d['eligible_bursts']}",
                number(d["median_seconds_detected_only"]),
                number(d["p95_seconds_detected_only"]),
            ]
        )
    leakage = o["leakage_comparison"]
    overlap = leakage["temporal_overlap"]["leakage_random_80"]
    leak_method = (
        f"The old random split placed **{overlap['test_windows_overlapping_train']:,} / {overlap['test_windows']:,} "
        f"({overlap['fraction_test_windows_overlapping_train']:.6%})** test windows in temporal overlap with training. "
        f"Controls use matched train fractions and fixed **{read(root, 'results/training_runs.json')['scenarios']['leakage_random_80']['models']['ensemble']['threshold']:g}** "
        "thresholds. Different test composition makes this a diagnostic, not a causal inflation estimate. "
        "Positive deltas favor random splitting; negative deltas do not. Inflation was not uniform."
    )
    leak_rows = []
    for name, delta in leakage["delta_random_minus_chronological"].items():
        leak_rows.append(
            [
                name,
                number(
                    scenarios["leakage_chronological_80"]["models"][name]["test"]["point"]["f1"]
                ),
                number(scenarios["leakage_random_80"]["models"][name]["test"]["point"]["f1"]),
                f"{delta['f1']:+.6f}",
                f"{delta['pr_auc']:+.6f}",
            ]
        )
    manifest = p["manifest"]
    stream_method = (
        f"Primary seed **{manifest['seed']}**, target **{manifest['target_events_per_second']:g} events/s** "
        f"for **{manifest['duration_seconds']:g} seconds**: **{p['input_events']:,}** acknowledged/consumed events "
        f"and **{p['received_unique_windows']} / {p['expected_windows']}** finalized windows. "
        f"Missing windows: **{p['missing_windows']}**; truth/count mismatches: **{p['ground_truth_window_mismatches']}**; "
        f"duplicate result messages: **{p['duplicate_result_messages']}**. Achieved offered rate "
        f"**{p['achieved_offered_events_per_second']:.6f} events/s**; steady offset-based source processing "
        f"**{p['lag']['steady_input_processing_events_per_second']:.6f} events/s**."
    )
    stream_rows, stream_delays = [], []
    for name, item in p["detectors"].items():
        metrics = item["window_metrics_observed_only"]
        stream_rows.append(
            [
                name,
                *(number(metrics[k]) for k in ("precision", "recall", "f1")),
                number(models[name]["test"]["point"]["f1"]),
            ]
        )
        stream_delays.append(
            [
                name,
                f"{item['detected_bursts']} / {item['eligible_bursts']}",
                number(item["median_time_to_detect_seconds_detected_only"]),
                number(item["p95_time_to_detect_seconds_detected_only"]),
            ]
        )
    always = s["always_positive_reference"]
    warning = (
        f"**Prevalence warning:** **{p['positive_window_rate']:.6%}** of primary windows were positive. "
        f"Always-positive precision/recall/F1 is **{always['precision']:.6f} / {always['recall']:.6f} / {always['f1']:.6f}**, "
        f"nearly matching Isolation Forest F1 **{p['detectors']['isolation_forest']['window_metrics_observed_only']['f1']:.6f}**. "
        "That high live baseline score is weak evidence of anomaly discrimination. No live retuning was performed."
    )
    latency = p["event_to_first_final_result_latency"]
    replay = p["batch_replay"]
    latency_text = (
        f"Event timestamp → earliest finalized containing result at Kafka broker LogAppendTime: "
        f"**p50 {latency['p50_seconds']:.6f}s; p95 {latency['p95_seconds']:.6f}s**, covering "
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
            number(run["lag"]["steady_input_processing_events_per_second"]),
            number(run["lag"]["lag_minimum_envelope_slope_events_per_second"]),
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
        f"Docker VM allocation **{env['docker']['MemTotal'] / 2**30:.6f} GiB**. "
        f"Spark driver/executor heap settings **{read(root, 'results/training_runs.json')['spark_config']['driver_memory']} / "
        f"{read(root, 'results/training_runs.json')['spark_config']['executor_memory']}**, "
        f"master **{read(root, 'results/training_runs.json')['spark_config']['master']}**. Container limits:\n\n"
        + table(["Container", "Memory limit GiB", "CPU limit"], resource_rows)
        + f"\n\nMaximum sampled total container working set **{s['sampled_resources']['maximum_sampled_total_container_memory_bytes'] / 2**30:.6f} GiB** "
        f"across **{s['sampled_resources']['samples']}** samples; not instantaneous peak or whole-host usage."
    )
    commands = (
        f"Prerequisites: **uv {config['uv']}** on PATH; Docker Desktop for streaming. `make setup` "
        f"installs the locked environment with project-local **Python {config['python']}** and Java. "
        "For checked-in summaries, no Kafka, model artifacts or cloud account is needed.\n\n"
        "```bash\nmake setup\nmake report\nmake reports-check\nmake lint\nmake test\n```\n\n"
        "Helm-dependent tests require the separate approved validator setup below; they skip explicitly "
        "when those binaries are absent. For a complete new local offline experiment:\n\n"
        "```bash\nmake data\nmake train\nmake evaluate\n```\n\n"
        f"Default data settings reproduce seed **{dataset['seed']}**, **{dataset['event_count']:,}** events and "
        f"anomaly probability **{dataset['anomaly_probability']:g}**. After streaming startup, dashboard "
        f"`http://localhost:{config['dashboard_host_port']}` and MLflow `http://localhost:{config['mlflow_host_port']}` "
        "are bound to loopback."
    )
    ci = (
        "The spec requires permission before installing Helm/kubeconform/kind. After approval, "
        "install the pinned binaries into ignored `.tools/bin` and validate offline:\n\n"
        "```bash\nbash scripts/local_env.sh python -m scripts.setup_manifest_tools\nmake validate-manifests\nmake ci-smoke\n```\n\n"
        f"Saved validation passed **{len(manifests['profiles'])}** Helm lint/template profiles and "
        f"**{manifests['total_validated_documents']}** Kubernetes documents (profile repeats count separately), "
        "plus the separate eksctl configuration schema. [Scope and pins](docs/PHASE_D.md). "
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
                [name, cell(item["test"], "f1"), cell(item["test"], "pr_auc")]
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
    }
    template = (root / "docs/README.template.md").read_text()
    for key, value in values.items():
        template = template.replace("{{" + key + "}}", value)
    if re.search(r"\{\{[A-Z_]+\}\}", template):
        raise ValueError("Unexpanded publication placeholder")
    cv = (
        "# Evidence-based CV bullets\n\nGenerated from saved offline/streaming evidence; synthetic data, local laptop only.\n\n"
        f"- Built a reproducible Kafka–Spark–MLflow–Flask anomaly-detection experiment on {dataset['event_count']:,} synthetic events; "
        f"used purged chronological evaluation and block bootstrap, measuring ensemble F1 {models['ensemble']['test']['point']['f1']:.6f} "
        f"against validation-selected baseline {best} F1 {models[best]['test']['point']['f1']:.6f}; "
        f"documented unseen latency/rare-template recall failures ({held_recall['latency_spike']:.6f}/{held_recall['rare_template_burst']:.6f}).\n"
        f"- Instrumented {p['input_events']:,} live synthetic events and {p['received_unique_windows']} finalized windows, "
        f"verified exact-input batch/stream feature and prediction parity, and measured broker-result latency "
        f"p50/p95 {latency['p50_seconds']:.3f}/{latency['p95_seconds']:.3f}s, including window/watermark waits.\n"
        f"- Measured a highest tested stable target of {s['highest_tested_stable_events_per_second']:g} events/s for "
        f"{stable['manifest']['duration_seconds']:g}s on a local {env['host_cpu']} laptop; "
        f"reported growing lag at {max(run['manifest']['target_events_per_second'] for run in s['load_tests']):g} events/s "
        "and kept EKS/KEDA claims limited to locally validated manifests, with no AWS deployment.\n"
    )
    provenance = {
        "inputs": {
            name: sha(root / name)
            for name in (*INPUTS, "results/training_runs.json", "docs/README.template.md")
        },
        "sections": {
            "headline/offline/held-out/labels/leakage/delays": "results/offline_metrics.json#/scenarios and /selection, /bootstrap, /leakage_comparison",
            "dataset/window/feature/label settings": "results/phase_a_metrics.json#/dataset",
            "streaming/latency/replay/load/resources": "results/streaming_metrics.json#/primary, /load_tests, /sampled_resources, /docker_environment",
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
