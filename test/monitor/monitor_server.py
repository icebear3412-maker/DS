"""Central monitor server: polls 3 gRPC node exporters concurrently and serves the Flask dashboard."""

import math
import os
import threading
import time
from collections import deque
from concurrent.futures import ThreadPoolExecutor, wait
from datetime import datetime

import grpc
from flask import Flask, jsonify, render_template, send_from_directory

import monitor_pb2
import monitor_pb2_grpc

# Target gRPC endpoints on the Docker bridge network (rpc-monitor-net).
NODES = {
    "node-01": "node-01:9101",
    "node-02": "node-02:9102",
    "node-03": "node-03:9103",
}

POLL_INTERVAL_SEC = 2.0  # Seconds between polling cycles
RPC_TIMEOUT_SEC = 1.5    # Max wait per node gRPC call before marking OFFLINE
HISTORY_SIZE = 60        # Max samples kept per node in memory (60 * 2s = 2 min)

metrics_lock = threading.Lock()
latest_metrics = {
    name: {
        "node_name": name,
        "status": "INITIALIZING",
        "cpu_percent": 0.0,
        "memory_used_mb": 0.0,
        "memory_total_mb": 0.0,
        "memory_percent": 0.0,
        "net_rx_kbps": 0.0,
        "net_tx_kbps": 0.0,
        "last_updated": "-",
        "error": "",
        "history": deque(maxlen=HISTORY_SIZE),
    }
    for name in NODES
}


def _validate_reply(reply) -> dict[str, float]:
    """Ensure all numeric metrics in a gRPC reply are finite and within valid bounds."""
    values = {
        "cpu_percent": float(reply.cpu_percent),
        "memory_used_mb": float(reply.memory_used_mb),
        "memory_total_mb": float(reply.memory_total_mb),
        "memory_percent": float(reply.memory_percent),
        "net_rx_kbps": float(reply.net_rx_kbps),
        "net_tx_kbps": float(reply.net_tx_kbps),
    }
    for key, val in values.items():
        if not math.isfinite(val):
            raise ValueError(f"Non-finite {key}")
    if not 0.0 <= values["cpu_percent"] <= 100.0:
        raise ValueError("cpu_percent out of range")
    if values["memory_used_mb"] < 0.0 or values["memory_total_mb"] <= 0.0:
        raise ValueError("Invalid memory values")
    if not 0.0 <= values["memory_percent"] <= 100.0:
        raise ValueError("memory_percent out of range")
    if values["net_rx_kbps"] < 0.0 or values["net_tx_kbps"] < 0.0:
        raise ValueError("Negative network rate")
    return values


def _poll_one(name: str, stub) -> None:
    """Poll a single node over gRPC and update its latest state and history."""
    timestamp = datetime.now().strftime("%H:%M:%S")  # 24-hour clock
    try:
        reply = stub.GetMetrics(
            monitor_pb2.MetricsRequest(requester="main-monitor"),
            timeout=RPC_TIMEOUT_SEC,
        )
        values = _validate_reply(reply)
        with metrics_lock:
            history = latest_metrics[name]["history"]
            history.append({
                "timestamp": timestamp,
                "cpu_percent": values["cpu_percent"],
                "memory_percent": values["memory_percent"],
                "net_rx_kbps": values["net_rx_kbps"],
                "net_tx_kbps": values["net_tx_kbps"],
            })
            latest_metrics[name] = {
                "node_name": reply.node_name or name,
                "status": "ONLINE",
                **values,
                "last_updated": timestamp,
                "error": "",
                "history": history,
            }
    except grpc.RpcError as exc:
        # Mark node OFFLINE while keeping its last known metrics and history visible.
        code = exc.code()
        err = code.name if code is not None else "RPC_ERROR"
        with metrics_lock:
            latest_metrics[name]["status"] = "OFFLINE"
            latest_metrics[name]["last_updated"] = timestamp
            latest_metrics[name]["error"] = err
    except Exception as exc:
        with metrics_lock:
            latest_metrics[name]["status"] = "OFFLINE"
            latest_metrics[name]["last_updated"] = timestamp
            latest_metrics[name]["error"] = f"{type(exc).__name__}: {exc}"[:120]


def poll_nodes():
    """Background loop that polls all configured nodes concurrently every POLL_INTERVAL_SEC."""
    stubs = {
        name: monitor_pb2_grpc.NodeExporterStub(grpc.insecure_channel(target))
        for name, target in NODES.items()
    }
    with ThreadPoolExecutor(max_workers=len(NODES)) as executor:
        while True:
            cycle_start = time.monotonic()
            futures = [
                executor.submit(_poll_one, name, stub)
                for name, stub in stubs.items()
            ]
            wait(futures, timeout=RPC_TIMEOUT_SEC + 0.5)
            elapsed = time.monotonic() - cycle_start
            time.sleep(max(0.0, POLL_INTERVAL_SEC - elapsed))


# Serve index.html and styles.css from the web/ directory.
WEB_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "web")
app = Flask(__name__, template_folder=WEB_DIR)


@app.route("/")
def index():
    """Render the live dashboard HTML page."""
    return render_template("index.html")


@app.route("/styles.css")
def styles():
    """Serve the dashboard stylesheet."""
    return send_from_directory(WEB_DIR, "styles.css")


@app.route("/api/metrics")
def api_metrics():
    """Return a JSON snapshot of all nodes, including their recent chart history."""
    with metrics_lock:
        return jsonify({
            k: {**v, "history": list(v["history"])}
            for k, v in latest_metrics.items()
        })


@app.route("/healthz")
def healthz():
    """Lightweight HTTP healthcheck endpoint for the monitor web server."""
    return jsonify({"status": "ok", "configured_nodes": len(NODES)})


if __name__ == "__main__":
    poller = threading.Thread(target=poll_nodes, daemon=True)
    poller.start()
    print("[main-monitor] Web dashboard running on http://0.0.0.0:9000", flush=True)
    app.run(host="0.0.0.0", port=9000, threaded=True, use_reloader=False)
