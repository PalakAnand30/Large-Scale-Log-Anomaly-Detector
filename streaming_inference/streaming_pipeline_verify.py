"""One-command local Kafka/Spark/MLflow/dashboard smoke check and measured runs."""

import argparse
import json
import logging

from streaming_inference.experiment import run_experiment


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", choices=("smoke", "primary", "load"), default="smoke")
    parser.add_argument("--rate", type=float)
    parser.add_argument("--duration", type=float)
    parser.add_argument("--seed", type=int)
    parser.add_argument("--anomaly-prob", type=float)
    parser.add_argument("--drain-timeout", type=float, default=240)
    args = parser.parse_args()
    defaults = {
        "smoke": (10, 40, 915, 0.02),
        "primary": (50, 600, 2026, 0.00011408346303826989),
        "load": (1000, 90, 777, 0.002),
    }
    rate, duration, seed, probability = defaults[args.mode]
    result = run_experiment(
        mode=args.mode,
        rate=args.rate if args.rate is not None else rate,
        duration=args.duration if args.duration is not None else duration,
        seed=args.seed if args.seed is not None else seed,
        anomaly_probability=args.anomaly_prob if args.anomaly_prob is not None else probability,
        replay=args.mode in ("smoke", "primary"),
        drain_timeout=args.drain_timeout,
    )
    print(
        json.dumps(
            {
                key: result[key]
                for key in (
                    "manifest",
                    "passed",
                    "detectors",
                    "event_to_first_final_result_latency",
                    "lag",
                    "mlflow_run_id",
                )
            },
            indent=2,
        )
    )
    if not result["passed"]:
        raise SystemExit(
            "Streaming run did not pass delivery/window/replay integrity checks; see saved evidence"
        )


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
    main()
