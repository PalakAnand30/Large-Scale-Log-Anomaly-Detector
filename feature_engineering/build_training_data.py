"""
Phase 2 -- Build the labeled batch training dataset.

Rather than requiring a live Kafka cluster just to produce training data, this script
reuses the exact same synthetic log generation logic from ingestion/log_producer.py
(imported directly) to generate a large batch of log events offline, with full
ground-truth labels, and writes them to local Parquet files for Phase 4's training job
to consume.

This guarantees the offline training distribution matches what the live producer would
emit -- same anomaly injection logic, just run in a tight loop instead of paced over
real time.
"""
import json
import logging
import pathlib
import sys

# Allow importing the producer's generation logic without needing a running Kafka broker
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1] / "ingestion"))
from log_producer import AnomalyState, generate_log_event, maybe_transition_anomaly_state  # noqa: E402

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
logger = logging.getLogger("build_training_data")

OUTPUT_DIR = pathlib.Path(__file__).resolve().parent / "data" / "raw_logs"


def generate_offline_dataset(n_events: int, anomaly_probability: float = 0.02) -> list[dict]:
    """Generates n_events synthetic log events with ground-truth anomaly labels,
    using the same generation/anomaly-injection logic as the live Kafka producer."""
    state = AnomalyState()
    events = []

    for i in range(n_events):
        state = maybe_transition_anomaly_state(state, anomaly_probability)
        event, is_anomalous = generate_log_event(state)
        event["ground_truth_anomalous"] = is_anomalous
        events.append(event)

        if (i + 1) % 50_000 == 0:
            logger.info(f"Generated {i + 1}/{n_events} events...")

    n_anomalous = sum(1 for e in events if e["ground_truth_anomalous"])
    logger.info(
        f"Done. {n_events} events generated, {n_anomalous} ({100 * n_anomalous / n_events:.1f}%) "
        f"flagged as ground-truth anomalous."
    )
    return events


def write_jsonl(events: list[dict], path: pathlib.Path):
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w") as f:
        for event in events:
            f.write(json.dumps(event) + "\n")
    logger.info(f"Wrote {len(events)} events -> {path}")


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Generate offline labeled log dataset")
    parser.add_argument("--n-events", type=int, default=200_000, help="Number of log events to generate")
    parser.add_argument("--anomaly-prob", type=float, default=0.02, help="Per-tick anomaly burst probability")
    parser.add_argument("--output", type=str, default=str(OUTPUT_DIR / "synthetic_logs.jsonl"))
    args = parser.parse_args()

    events = generate_offline_dataset(args.n_events, args.anomaly_prob)
    write_jsonl(events, pathlib.Path(args.output))
