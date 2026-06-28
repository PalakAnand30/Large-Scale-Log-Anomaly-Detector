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
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from enum import Enum

from kafka import KafkaProducer

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
logger = logging.getLogger("log_producer")

KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC_NAME = "raw-logs"

SERVICES = ["checkout-service", "auth-service", "inventory-service", "payment-service", "search-service"]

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


def _rand_latency(anomalous: bool) -> int:
    if anomalous:
        return random.randint(2000, 8000)  # ms, clearly degraded
    return random.randint(5, 300)


def _make_normal_log(service: str, anomalous_latency: bool = False) -> dict:
    template = random.choice(NORMAL_TEMPLATES)
    latency_ms = _rand_latency(anomalous_latency)
    message = template.format(
        method=random.choice(METHODS),
        path=random.choice(PATHS),
        latency_ms=latency_ms,
        user_id=str(uuid.uuid4())[:8],
        cache_key=str(uuid.uuid4())[:6],
    )
    return {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "service": service,
        "level": "INFO",
        "status_code": 200,
        "latency_ms": latency_ms,
        "message": message,
        "template_id": NORMAL_TEMPLATES.index(template),
    }


def _make_error_log(service: str) -> dict:
    template = random.choice(ERROR_TEMPLATES)
    latency_ms = _rand_latency(anomalous=True)
    message = template.format(
        method=random.choice(METHODS),
        path=random.choice(PATHS),
        latency_ms=latency_ms,
        status_code=random.choice([500, 502, 503, 504]),
        service=random.choice(SERVICES),
        module=random.choice(["billing", "auth", "cart", "search"]),
        client_id=str(uuid.uuid4())[:8],
    )
    return {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "service": service,
        "level": "ERROR",
        "status_code": random.choice([500, 502, 503, 504]),
        "latency_ms": latency_ms,
        "message": message,
        "template_id": 100 + ERROR_TEMPLATES.index(template),
    }


def _make_rare_log(service: str) -> dict:
    template = random.choice(RARE_TEMPLATES)
    message = template.format(
        worker_id=random.randint(1, 20),
        table=random.choice(["orders", "users", "inventory"]),
        client_id=str(uuid.uuid4())[:8],
        service=random.choice(SERVICES),
    )
    return {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "service": service,
        "level": "WARN",
        "status_code": 200,
        "latency_ms": _rand_latency(anomalous=False),
        "message": message,
        "template_id": 200 + RARE_TEMPLATES.index(template),
    }


def generate_log_event(state: AnomalyState) -> tuple[dict, bool]:
    """Generates one log event according to the current anomaly state.
    Returns (event_dict, is_anomalous_ground_truth)."""
    service = random.choice(SERVICES)

    if state.mode == AnomalyMode.ERROR_SPIKE:
        # During an error spike, ~70% of events are errors instead of the normal ~2%
        if random.random() < 0.70:
            return _make_error_log(service), True
        return _make_normal_log(service), True  # window still counts as anomalous

    if state.mode == AnomalyMode.LATENCY_SPIKE:
        return _make_normal_log(service, anomalous_latency=True), True

    if state.mode == AnomalyMode.RARE_TEMPLATE_BURST:
        if random.random() < 0.5:
            return _make_rare_log(service), True
        return _make_normal_log(service), True

    # Normal traffic: occasional baseline error rate (~2%) is expected and NOT anomalous
    if random.random() < 0.02:
        return _make_error_log(service), False
    return _make_normal_log(service), False


def maybe_transition_anomaly_state(state: AnomalyState, anomaly_probability: float = 0.01) -> AnomalyState:
    """Randomly triggers an anomaly burst, or continues/ends the current one."""
    if state.remaining_ticks > 0:
        state.remaining_ticks -= 1
        if state.remaining_ticks == 0:
            logger.info(f"Anomaly burst ended: {state.mode.value}")
            return AnomalyState(mode=AnomalyMode.NORMAL, remaining_ticks=0)
        return state

    if random.random() < anomaly_probability:
        new_mode = random.choice([AnomalyMode.ERROR_SPIKE, AnomalyMode.LATENCY_SPIKE, AnomalyMode.RARE_TEMPLATE_BURST])
        duration = random.randint(20, 60)  # ticks (roughly seconds, depending on sleep interval)
        logger.warning(f"Anomaly burst starting: {new_mode.value} for {duration} ticks")
        return AnomalyState(mode=new_mode, remaining_ticks=duration)

    return state


def run_producer(events_per_second: float = 20.0, anomaly_probability: float = 0.01):
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8") if k else None,
    )
    logger.info(f"Connected to Kafka at {KAFKA_BOOTSTRAP_SERVERS}, publishing to '{TOPIC_NAME}'")

    state = AnomalyState()
    sleep_interval = 1.0 / events_per_second
    sent = 0

    try:
        while True:
            state = maybe_transition_anomaly_state(state, anomaly_probability)
            event, is_anomalous = generate_log_event(state)
            event["ground_truth_anomalous"] = is_anomalous  # only used for offline labeling/eval, not a model input

            producer.send(TOPIC_NAME, key=event["service"], value=event)
            sent += 1

            if sent % 500 == 0:
                logger.info(f"Sent {sent} events. Current mode: {state.mode.value}")

            time.sleep(sleep_interval)
    except KeyboardInterrupt:
        logger.info(f"Stopping producer. Total events sent: {sent}")
    finally:
        producer.flush()
        producer.close()


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Synthetic log producer for Kafka")
    parser.add_argument("--rate", type=float, default=20.0, help="Events per second")
    parser.add_argument("--anomaly-prob", type=float, default=0.01, help="Per-tick probability of starting an anomaly burst")
    args = parser.parse_args()

    run_producer(events_per_second=args.rate, anomaly_probability=args.anomaly_prob)
