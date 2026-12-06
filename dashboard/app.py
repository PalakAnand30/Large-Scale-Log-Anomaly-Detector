"""Local dashboard with bounded, deduplicated finalized service/window records."""

import json
import logging
import os
import threading
import time
from collections import OrderedDict

from flask import Flask, jsonify, render_template_string, request
from kafka import KafkaConsumer

from streaming_inference.common import window_key

LOGGER = logging.getLogger(__name__)


class WindowStore:
    def __init__(self, capacity=5000):
        self.capacity = capacity
        self.windows = OrderedDict()
        self.lock = threading.Lock()
        self.connected = threading.Event()
        self.messages = 0
        self.duplicates = 0

    def accept(self, record):
        key = window_key(record)
        if record.get("finalized") is not True:
            raise ValueError("dashboard accepts finalized windows only")
        with self.lock:
            self.messages += 1
            self.duplicates += key in self.windows
            self.windows[key] = dict(record, received_at_epoch=time.time())
            self.windows.move_to_end(key)
            while len(self.windows) > self.capacity:
                self.windows.popitem(last=False)

    def snapshot(self, run_id=None):
        with self.lock:
            rows = list(self.windows.values())
            messages, duplicates = self.messages, self.duplicates
        if run_id:
            rows = [row for row in rows if row["run_id"] == run_id]
        rows.sort(key=lambda row: (row["window_end"], row["service"]))
        return {
            "total_windows": len(rows),
            "anomalous_windows": sum(row["is_anomaly"] for row in rows),
            "anomaly_rate": sum(row["is_anomaly"] for row in rows) / len(rows) if rows else 0,
            "messages_received": messages,
            "duplicate_messages": duplicates,
            "windows": list(reversed(rows[-200:])),
            "connected": self.connected.is_set(),
            "run_ids": sorted({row["run_id"] for row in rows}),
        }


def consumer_loop(store):
    while True:
        consumer = None
        try:
            consumer = KafkaConsumer(
                "anomaly-results",
                bootstrap_servers=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
                value_deserializer=lambda value: json.loads(value),
                auto_offset_reset="earliest",
                enable_auto_commit=False,
                group_id="log-anomaly-dashboard",
            )
            while True:
                batches = consumer.poll(timeout_ms=1000)
                if consumer.assignment():
                    store.connected.set()
                for messages in batches.values():
                    for message in messages:
                        store.accept(message.value)
        except Exception:
            store.connected.clear()
            LOGGER.exception("Dashboard Kafka consumer failed; reconnecting")
            time.sleep(2)
        finally:
            if consumer is not None:
                consumer.close()


DASHBOARD_HTML = """<!doctype html>
<html lang="en"><head><meta charset="utf-8"><title>Log Anomaly Detector</title>
<style>
body{font-family:system-ui,sans-serif;margin:0;background:#0f1724;color:#e8edf3}
main{max-width:1300px;margin:36px auto;padding:0 24px}h1{font-size:28px;margin-bottom:6px}
.sub{color:#9eacbd}.top{display:flex;justify-content:space-between;align-items:center}.live{color:#4ed6b2}
.cards{display:flex;gap:16px;margin:26px 0}.card{background:#1b293b;border:1px solid #2c4057;border-radius:12px;padding:18px 24px;flex:1}
.number{font-size:30px;font-weight:650;color:#5be0bc}.label{color:#a9b8ca;font-size:13px;margin-top:5px}
.panel{background:#172436;border:1px solid #2c4057;border-radius:12px;padding:18px;margin-bottom:24px}
canvas{width:100%;height:180px}table{width:100%;border-collapse:collapse;font-size:13px}
th,td{text-align:left;padding:12px 10px;border-bottom:1px solid #2b3a4f}th{color:#a9b8ca}
.flag{color:#ff8d91;font-weight:650}.normal{color:#5be0bc}.small{font-size:12px;color:#9eacbd;overflow-wrap:anywhere}
</style></head><body><main>
<div class="top"><div><h1>Log Anomaly Detector</h1><div class="sub">Local Kafka · Spark · MLflow pipeline</div></div><div id="connection" class="live">Connecting…</div></div>
<div class="cards"><div class="card"><div id="total" class="number">—</div><div class="label">Finalized windows</div></div><div class="card"><div id="flagged" class="number">—</div><div class="label">Flagged windows</div></div><div class="card"><div id="rate" class="number">—</div><div class="label">Flagged share</div></div><div class="card"><div id="model" class="number" style="font-size:22px">—</div><div class="label">Frozen detector</div></div></div>
<div class="panel"><div class="sub">Recent finalized window scores</div><canvas id="chart" width="1200" height="180"></canvas></div>
<div class="panel"><div class="small" id="run"></div><table><thead><tr><th>Window end (UTC)</th><th>Service</th><th>Requests</th><th>HTTP error rate</th><th>Score</th><th>Status</th></tr></thead><tbody id="rows"></tbody></table></div>
<p class="small">Synthetic log traffic. Each service/window is counted once. Flagged share is not detection accuracy.</p>
</main><script>
const params=new URLSearchParams(location.search); const runId=params.get('run_id');
function addCell(row,text,className=''){const cell=document.createElement('td');cell.textContent=text;cell.className=className;row.appendChild(cell)}
async function refresh(){try{const res=await fetch('/api/anomalies'+(runId?'?run_id='+encodeURIComponent(runId):''));const d=await res.json();
document.getElementById('total').textContent=d.total_windows;document.getElementById('flagged').textContent=d.anomalous_windows;document.getElementById('rate').textContent=(100*d.anomaly_rate).toFixed(1)+'%';document.getElementById('connection').textContent=d.connected?'● Kafka connected':'Reconnecting…';document.getElementById('model').textContent=d.windows[0]?.selected_model?.replaceAll('_',' ')||'Waiting';document.getElementById('run').textContent=runId||d.run_ids.at(-1)||'Waiting for finalized windows';
const body=document.getElementById('rows');body.replaceChildren();for(const w of d.windows.slice(0,18)){const tr=document.createElement('tr');addCell(tr,w.window_end.slice(0,19).replace('T',' '));addCell(tr,w.service);addCell(tr,w.request_count);addCell(tr,(100*w.error_rate).toFixed(1)+'%');addCell(tr,w.anomaly_score.toFixed(3));addCell(tr,w.is_anomaly?'ANOMALY':'Normal',w.is_anomaly?'flag':'normal');body.appendChild(tr)}
const c=document.getElementById('chart'),ctx=c.getContext('2d');ctx.clearRect(0,0,c.width,c.height);const ws=d.windows.slice().reverse();ctx.strokeStyle='#40546d';ctx.beginPath();ctx.moveTo(12,160);ctx.lineTo(1180,160);ctx.stroke();ctx.fillStyle='#9eacbd';ctx.fillText('0',0,162);ctx.fillText('1',0,16);ctx.strokeStyle='#5be0bc';ctx.lineWidth=2;ctx.beginPath();ws.forEach((w,i)=>{const x=18+i*1155/Math.max(ws.length-1,1),y=160-w.anomaly_score*145;i?ctx.lineTo(x,y):ctx.moveTo(x,y)});ctx.stroke();if(ws.length){const y=160-ws[0].selected_threshold*145;ctx.setLineDash([6,5]);ctx.strokeStyle='#e5aa66';ctx.beginPath();ctx.moveTo(18,y);ctx.lineTo(1180,y);ctx.stroke();ctx.setLineDash([])}}catch(e){document.getElementById('connection').textContent='Waiting for service'}}refresh();setInterval(refresh,2000);
</script></body></html>"""


def create_app(start_consumer=True, store=None):
    store = store or WindowStore()
    application = Flask(__name__)
    application.config["WINDOW_STORE"] = store

    @application.get("/health")
    def health():
        return jsonify(status="ok")

    @application.get("/ready")
    def ready():
        return jsonify(
            status="ready" if store.connected.is_set() else "waiting_for_kafka"
        ), 200 if store.connected.is_set() else 503

    @application.get("/api/anomalies")
    def anomalies():
        return jsonify(store.snapshot(request.args.get("run_id")))

    @application.get("/")
    def page():
        return render_template_string(DASHBOARD_HTML)

    if start_consumer:
        threading.Thread(target=consumer_loop, args=(store,), daemon=True).start()
    return application


# Imports and test clients have no Kafka side effects.
app = create_app(start_consumer=False)

if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    create_app().run(host="0.0.0.0", port=8080, debug=False)
