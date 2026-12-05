"""
Phase 6 -- Flask dashboard.

Runs a background thread consuming the `anomaly-results` Kafka topic (written by
Phase 5's inference job) into an in-memory rolling buffer, and exposes:
  - GET  /                a live HTML dashboard (auto-refreshing chart + recent table)
  - GET  /api/anomalies   JSON of recent windows (for the dashboard's JS, or any client)
  - GET  /health          liveness probe (process is up)
  - GET  /ready           readiness probe (Kafka consumer thread is connected and running)

In-memory storage is a deliberate simplification for this project's scale -- a
production version handling multi-pod horizontal scaling would back this with a shared
store (Redis, Postgres) so every replica sees the same data instead of each pod having
its own private buffer. Called out explicitly here rather than silently glossed over.
"""

import json
import logging
import os
import threading
import time
from collections import deque
from datetime import datetime, timezone

from flask import Flask, jsonify, render_template_string
from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
logger = logging.getLogger("dashboard")

KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
ANOMALY_RESULTS_TOPIC = "anomaly-results"
MAX_BUFFER_SIZE = 500

app = Flask(__name__)

# ---- Shared state (in-memory; see module docstring for why) ----
_buffer_lock = threading.Lock()
_recent_windows = deque(maxlen=MAX_BUFFER_SIZE)
_consumer_connected = threading.Event()


def kafka_consumer_loop():
    """Background thread: continuously reads anomaly-results and appends to the buffer."""
    while True:
        try:
            consumer = KafkaConsumer(
                ANOMALY_RESULTS_TOPIC,
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                value_deserializer=lambda v: json.loads(v.decode("utf-8")),
                auto_offset_reset="latest",
                group_id="dashboard-consumer",
            )
            _consumer_connected.set()
            logger.info(f"Connected to Kafka, consuming '{ANOMALY_RESULTS_TOPIC}'")

            for message in consumer:
                record = message.value
                record["_received_at"] = datetime.now(timezone.utc).isoformat()
                with _buffer_lock:
                    _recent_windows.append(record)

        except NoBrokersAvailable:
            _consumer_connected.clear()
            logger.warning("Kafka brokers not available, retrying in 5s...")
            time.sleep(5)
        except Exception as e:
            _consumer_connected.clear()
            logger.error(f"Kafka consumer loop error: {e}, retrying in 5s...")
            time.sleep(5)


@app.route("/health")
def health():
    """Liveness probe -- process is up and serving requests."""
    return jsonify({"status": "ok"}), 200


@app.route("/ready")
def ready():
    """Readiness probe -- only ready once the Kafka consumer thread has connected."""
    if _consumer_connected.is_set():
        return jsonify({"status": "ready"}), 200
    return jsonify({"status": "not_ready", "reason": "kafka_consumer_not_connected"}), 503


@app.route("/api/anomalies")
def api_anomalies():
    with _buffer_lock:
        windows = list(_recent_windows)

    total = len(windows)
    anomalous = sum(1 for w in windows if w.get("is_anomaly"))
    return jsonify(
        {
            "total_windows": total,
            "anomalous_windows": anomalous,
            "anomaly_rate": (anomalous / total) if total > 0 else 0.0,
            "windows": list(reversed(windows[-100:])),  # most recent first
        }
    )


DASHBOARD_HTML = """
<!DOCTYPE html>
<html>
<head>
  <title>Log Anomaly Detector Dashboard</title>
  <meta charset="utf-8">
  <style>
    body { font-family: -apple-system, Arial, sans-serif; margin: 2rem; background: #0f1419; color: #e6e6e6; }
    h1 { color: #4dd9c0; }
    .stats { display: flex; gap: 1.5rem; margin-bottom: 1.5rem; }
    .stat-card { background: #1a2230; border-radius: 8px; padding: 1rem 1.5rem; }
    .stat-value { font-size: 1.8rem; font-weight: bold; }
    .stat-label { font-size: 0.85rem; color: #9aa5b1; }
    table { width: 100%; border-collapse: collapse; margin-top: 1rem; }
    th, td { text-align: left; padding: 0.5rem 0.75rem; border-bottom: 1px solid #2a3441; font-size: 0.9rem; }
    th { color: #9aa5b1; font-weight: 500; }
    .anomaly-row { background: rgba(255, 99, 99, 0.12); }
    .badge-anomaly { color: #ff6363; font-weight: bold; }
    .badge-normal { color: #4dd9c0; }
  </style>
</head>
<body>
  <h1>Log Anomaly Detector</h1>
  <div class="stats" id="stats"></div>
  <table id="results-table">
    <thead>
      <tr>
        <th>Window start</th><th>Service</th><th>Requests</th><th>Error rate</th>
        <th>Avg latency (ms)</th><th>Anomaly score</th><th>Status</th>
      </tr>
    </thead>
    <tbody id="results-body"></tbody>
  </table>

  <script>
    async function refresh() {
      const res = await fetch('/api/anomalies');
      const data = await res.json();

      document.getElementById('stats').innerHTML = `
        <div class="stat-card"><div class="stat-value">${data.total_windows}</div><div class="stat-label">Windows tracked</div></div>
        <div class="stat-card"><div class="stat-value">${data.anomalous_windows}</div><div class="stat-label">Anomalous windows</div></div>
        <div class="stat-card"><div class="stat-value">${(data.anomaly_rate * 100).toFixed(1)}%</div><div class="stat-label">Anomaly rate</div></div>
      `;

      const rows = data.windows.map(w => `
        <tr class="${w.is_anomaly ? 'anomaly-row' : ''}">
          <td>${w.window_start_str || ''}</td>
          <td>${w.service || ''}</td>
          <td>${w.request_count ?? ''}</td>
          <td>${((w.error_rate ?? 0) * 100).toFixed(1)}%</td>
          <td>${(w.avg_latency_ms ?? 0).toFixed(0)}</td>
          <td>${(w.anomaly_score ?? 0).toFixed(3)}</td>
          <td class="${w.is_anomaly ? 'badge-anomaly' : 'badge-normal'}">${w.is_anomaly ? 'ANOMALY' : 'normal'}</td>
        </tr>
      `).join('');
      document.getElementById('results-body').innerHTML = rows;
    }

    refresh();
    setInterval(refresh, 5000);
  </script>
</body>
</html>
"""


@app.route("/")
def dashboard():
    return render_template_string(DASHBOARD_HTML)


def start_background_consumer():
    thread = threading.Thread(target=kafka_consumer_loop, daemon=True)
    thread.start()
    logger.info("Started background Kafka consumer thread")


# Start the consumer thread at import time (not just under __main__) so it also runs
# correctly under a WSGI server like gunicorn, which imports this module directly
# rather than executing it as a script.
start_background_consumer()


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=8080, debug=False)
