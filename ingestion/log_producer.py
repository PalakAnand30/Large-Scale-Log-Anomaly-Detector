"""
Phase 1 -- Synthetic log producer.

Simulates a realistic web-service log stream and publishes it to the Kafka
`raw-logs` topic. Periodically injects anomaly bursts (error-rate spikes, latency
spikes, and rare/unseen log templates) so the resulting dataset has real, known
ground truth -- the producer's injected-anomaly state IS the label source used in
Phase 2's feature/label generation.

No real production or customer log data is used anywhere -- everything here is
synthetically generated.
"""

import json
import logging
import os
import random
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from enum import Enum
from math import isfinite

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
logger = logging.getLogger("log_producer")

KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC_NAME = "raw-logs"

SERVICES = [
    "checkout-service",
    "auth-service",
    "inventory-service",
    "payment-service",
    "search-service",
]

NORMAL_TEMPLATES = [
    "Request {method} {path} completed in {latency_ms}ms",
    "User {user_id} authenticated successfully",
    "Cache hit for key {cache_key}",
    "Database query executed in {latency_ms}ms",
    "Health check OK",
]

ERROR_TEMPLATES = [
    "Request {method} {path} failed with status {status_code}",
    "Database connection timeout after {latency_ms}ms",
    "Upstream service {service} returned 503",
    "Null pointer exception in module {module}",
    "Rate limit exceeded for client {client_id}",
]

RARE_TEMPLATES = [
    "FATAL: out-of-memory condition detected on worker {worker_id}",
    "Unexpected schema migration triggered for table {table}",
    "Deprecated API version called by client {client_id}; will be removed soon",
    "Circuit breaker OPEN for downstream {service}",
]

METHODS = ["GET", "POST", "PUT", "DELETE"]
PATHS = ["/api/v1/cart", "/api/v1/login", "/api/v1/search", "/api/v1/orders", "/api/v1/inventory"]


class AnomalyMode(str, Enum):
    NORMAL = "normal"
    ERROR_SPIKE = "error_spike"
    LATENCY_SPIKE = "latency_spike"
    RARE_TEMPLATE_BURST = "rare_template_burst"


@dataclass
class AnomalyState:
    mode: AnomalyMode = AnomalyMode.NORMAL
    remaining_ticks: int = 0


def _rand_latency(anomalous: bool, rng: random.Random) -> int:
    if anomalous:
        return rng.randint(2000, 8000)  # ms, clearly degraded
    return rng.randint(5, 300)


def _make_normal_log(service: str, rng: random.Random, anomalous_latency: bool = False) -> dict:
    template = rng.choice(NORMAL_TEMPLATES)
    latency_ms = _rand_latency(anomalous_latency, rng)
    message = template.format(
        method=rng.choice(METHODS),
        path=rng.choice(PATHS),
        latency_ms=latency_ms,
        user_id=f"{rng.getrandbits(32):08x}",
        cache_key=f"{rng.getrandbits(24):06x}",
    )
    return {
        "service": service,
        "level": "INFO",
        "status_code": 200,
        "latency_ms": latency_ms,
        "message": message,
        "template_id": NORMAL_TEMPLATES.index(template),
    }


def _make_error_log(service: str, rng: random.Random) -> dict:
    template = rng.choice(ERROR_TEMPLATES)
    latency_ms = _rand_latency(anomalous=True, rng=rng)
    status_code = rng.choice([500, 502, 503, 504])
    message = template.format(
        method=rng.choice(METHODS),
        path=rng.choice(PATHS),
        latency_ms=latency_ms,
        status_code=status_code,
        service=rng.choice(SERVICES),
        module=rng.choice(["billing", "auth", "cart", "search"]),
        client_id=f"{rng.getrandbits(32):08x}",
    )
    return {
        "service": service,
        "level": "ERROR",
        "status_code": status_code,
        "latency_ms": latency_ms,
        "message": message,
        "template_id": 100 + ERROR_TEMPLATES.index(template),
    }


def _make_rare_log(service: str, rng: random.Random) -> dict:
    template = rng.choice(RARE_TEMPLATES)
    message = template.format(
        worker_id=rng.randint(1, 20),
        table=rng.choice(["orders", "users", "inventory"]),
        client_id=f"{rng.getrandbits(32):08x}",
        service=rng.choice(SERVICES),
    )
    return {
        "service": service,
        "level": "WARN",
        "status_code": 200,
        "latency_ms": _rand_latency(anomalous=False, rng=rng),
        "message": message,
        "template_id": 200 + RARE_TEMPLATES.index(template),
    }


def generate_log_event(state: AnomalyState, rng: random.Random) -> tuple[dict, bool]:
    """Generates one log event according to the current anomaly state.
    Returns (event_dict, is_anomalous_ground_truth)."""
    service = rng.choice(SERVICES)

    if state.mode == AnomalyMode.ERROR_SPIKE:
        # During an error spike, ~70% of events are errors instead of the normal ~2%
        if rng.random() < 0.70:
            return _make_error_log(service, rng), True
        return _make_normal_log(service, rng), True  # window still counts as anomalous

    if state.mode == AnomalyMode.LATENCY_SPIKE:
        return _make_normal_log(service, rng, anomalous_latency=True), True

    if state.mode == AnomalyMode.RARE_TEMPLATE_BURST:
        if rng.random() < 0.5:
            return _make_rare_log(service, rng), True
        return _make_normal_log(service, rng), True

    # Normal traffic: occasional baseline error rate (~2%) is expected and NOT anomalous
    if rng.random() < 0.02:
        return _make_error_log(service, rng), False
    return _make_normal_log(service, rng), False


def maybe_transition_anomaly_state(
    state: AnomalyState, anomaly_probability: float, rng: random.Random
) -> AnomalyState:
    """Randomly triggers an anomaly burst, or continues/ends the current one."""
    if state.remaining_ticks > 0:
        state.remaining_ticks -= 1
        if state.remaining_ticks == 0:
            logger.debug(f"Anomaly burst ended: {state.mode.value}")
            return AnomalyState(mode=AnomalyMode.NORMAL, remaining_ticks=0)
        return state

    if rng.random() < anomaly_probability:
        new_mode = rng.choice(
            [AnomalyMode.ERROR_SPIKE, AnomalyMode.LATENCY_SPIKE, AnomalyMode.RARE_TEMPLATE_BURST]
        )
        duration = rng.randint(20, 60)  # ticks (roughly seconds, depending on sleep interval)
        logger.debug(f"Anomaly burst starting: {new_mode.value} for {duration} ticks")
        return AnomalyState(mode=new_mode, remaining_ticks=duration)

    return state


DEFAULT_START_TIME = "2025-01-01T00:00:00+00:00"
GENERATOR_VERSION = 2


def parse_start_time(value: str) -> datetime:
    timestamp = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if timestamp.tzinfo is None:
        raise ValueError("start time must include a timezone")
    return timestamp.astimezone(timezone.utc)


def iter_log_events(
    n_events: int | None,
    *,
    seed: int = 42,
    anomaly_probability: float = 0.02,
    events_per_second: float = 2.0,
    start_time: str = DEFAULT_START_TIME,
):
    """Shared offline/live source. One transition tick per event, not per second.

    All payload fields (including IDs and timestamps) depend only on these settings.
    Burst labels mark *every* event during a burst, including normal-looking events.
    """
    if n_events is not None and n_events < 0:
        raise ValueError("n_events must be nonnegative")
    if not isfinite(events_per_second) or events_per_second <= 0:
        raise ValueError("events_per_second must be finite and positive")
    if not 0 <= anomaly_probability <= 1:
        raise ValueError("anomaly_probability must be between zero and one")
    start = parse_start_time(start_time)
    rng = random.Random(seed)
    state = AnomalyState()
    burst_id = 0
    index = 0
    while n_events is None or index < n_events:
        previous_mode = state.mode
        state = maybe_transition_anomaly_state(state, anomaly_probability, rng)
        if previous_mode == AnomalyMode.NORMAL and state.mode != AnomalyMode.NORMAL:
            burst_id += 1
        event, is_anomalous = generate_log_event(state, rng)
        event.update(
            timestamp=(start + timedelta(seconds=index / events_per_second)).isoformat(),
            event_id=index,
            ground_truth_anomalous=is_anomalous,
            anomaly_type=state.mode.value,
            burst_id=burst_id if is_anomalous else None,
        )
        yield event
        index += 1


def run_producer(
    events_per_second: float = 20.0,
    anomaly_probability: float = 0.01,
    seed: int = 42,
    start_time: str | None = None,
    duration: float | None = None,
):
    from kafka import KafkaProducer

    if duration is not None and (not isfinite(duration) or duration <= 0):
        raise ValueError("duration must be finite and positive")
    start_time = start_time or datetime.now(timezone.utc).isoformat()
    n_events = None if duration is None else int(duration * events_per_second)
    events = iter_log_events(
        n_events,
        seed=seed,
        anomaly_probability=anomaly_probability,
        events_per_second=events_per_second,
        start_time=start_time,
    )
    # Validate settings before connecting to Kafka.
    first = next(events, None)
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
        key_serializer=lambda key: key.encode("utf-8"),
    )
    logger.info(
        "Producer seed=%s start_time=%s rate=%s anomaly_probability=%s duration=%s",
        seed,
        start_time,
        events_per_second,
        anomaly_probability,
        duration,
    )
    from itertools import chain

    sent = 0
    started = time.monotonic()
    try:
        for event in chain(() if first is None else (first,), events):
            time.sleep(max(0, started + sent / events_per_second - time.monotonic()))
            producer.send(TOPIC_NAME, key=event["service"], value=event)
            sent += 1
    except KeyboardInterrupt:
        logger.info("Stopping producer after %s events", sent)
    finally:
        producer.flush()
        producer.close()


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Seeded synthetic log producer for Kafka")
    parser.add_argument("--rate", type=float, default=20.0)
    parser.add_argument("--anomaly-prob", type=float, default=0.01)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--start-time", help="ISO timestamp; defaults to current UTC time")
    parser.add_argument(
        "--duration", type=float, help="Seconds to produce; otherwise until interrupted"
    )
    args = parser.parse_args()
    run_producer(args.rate, args.anomaly_prob, args.seed, args.start_time, args.duration)
