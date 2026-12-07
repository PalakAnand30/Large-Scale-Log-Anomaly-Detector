"""Choose a burst-start probability from a renewal-model expectation, not run outcomes."""

import json
from pathlib import Path

import numpy as np

from ingestion.log_producer import SERVICES


def expected_positive_window_rate(probability, events_per_window, services=len(SERVICES)):
    """Stationary generator state plus independent service assignment in a full window.

    State zero is normal; states 1..60 are remaining anomalous-event ticks.
    A burst's duration is uniform on 20..60. Track probability mass conditional
    on never seeing an anomalous event for one particular service in the window.
    This is an expectation, not a prediction of a particular seed or edge window.
    """
    durations = np.arange(20, 61)
    normal = 1 / (1 + probability * durations.mean())
    mass = np.r_[normal, [normal * probability * np.mean(durations >= r) for r in range(1, 61)]]
    miss_service = 1 - 1 / services
    for _ in range(events_per_window):
        next_mass = np.zeros(61)
        next_mass[0] = mass[0] * (1 - probability) + mass[1]
        next_mass[1:60] = mass[2:61] * miss_service
        next_mass[20:61] += mass[0] * probability / len(durations) * miss_service
        mass = next_mass
    return float(1 - mass.sum())


def main():
    offline = json.loads(Path("results/offline_metrics.json").read_text())
    measured = json.loads(Path("results/streaming_metrics.json").read_text())["primary"]["manifest"]
    point = offline["scenarios"]["chronological_any"]["models"]["random_forest"]["test"]["point"]
    target = point["positives"] / point["rows"]
    events_per_window = int(measured["target_events_per_second"] * 30)
    low, high = 0.0, measured["anomaly_probability_per_normal_state_event"]
    for _ in range(45):
        middle = (low + high) / 2
        if expected_positive_window_rate(middle, events_per_window) < target:
            low = middle
        else:
            high = middle
    chosen = (low + high) / 2
    plan = {
        "target_positive_window_rate": target,
        "target_source": "offline_metrics.json chronological test positives / rows",
        "chosen_anomaly_probability": chosen,
        "expected_full_window_positive_rate": expected_positive_window_rate(
            chosen, events_per_window
        ),
        "rate": measured["target_events_per_second"],
        "duration": measured["duration_seconds"],
        "seed": measured["seed"],
        "events_per_full_window": events_per_window,
        "assumptions": "stationary burst renewal process, uniform 20..60-event bursts, independent uniform service choice; full 30s window",
        "limits": "finite single-seed capture, normal initial state and partial boundary windows can differ substantially; no outcome-based reselection or extra rerun",
        "live_runs_authorized": 1,
        "models_and_thresholds": "frozen original serving bundle; no fitting or tuning",
    }
    Path("results/stream_prevalence_plan.json").write_text(json.dumps(plan, indent=2) + "\n")
    print(json.dumps(plan, indent=2))


if __name__ == "__main__":
    main()
