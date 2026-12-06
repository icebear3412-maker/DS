"""Poll resource exporters over gRPC and serve a small monitoring dashboard API."""

from __future__ import annotations

import logging
import math
import os
import threading
import time
from collections import deque
from concurrent.futures import ThreadPoolExecutor, wait
from dataclasses import dataclass
from typing import Mapping, Sequence

import grpc
from flask import Flask, jsonify, render_template

from proto import monitor_pb2, monitor_pb2_grpc


LOGGER = logging.getLogger("resource_monitor")


@dataclass(frozen=True)
class NodeTarget:
    name: str
    address: str


class Monitor:
    """Poll configured exporters concurrently and keep a bounded history per node."""

    def __init__(
        self,
        targets: Sequence[NodeTarget],
        *,
        rpc_timeout: float = 1.0,
        poll_interval: float = 2.0,
        history_size: int = 120,
        stubs: Mapping[str, object] | None = None,
        wall_time=time.time,
        monotonic=time.monotonic,
    ) -> None:
        if not targets:
            raise ValueError("At least one node target is required")
        if rpc_timeout <= 0 or poll_interval <= 0 or history_size < 1:
            raise ValueError("Timeouts and intervals must be positive; history_size must be at least 1")

        self.targets = tuple(targets)
        self.rpc_timeout = float(rpc_timeout)
        self.poll_interval = float(poll_interval)
        self.history_size = int(history_size)
        self._wall_time = wall_time
        self._monotonic = monotonic
        self._lock = threading.RLock()
        self._poll_lock = threading.Lock()
        self._stop_event = threading.Event()
        self._poller: threading.Thread | None = None
        self._closed = False
        self._executor = ThreadPoolExecutor(
            max_workers=len(self.targets), thread_name_prefix="node-poll"
        )
        self._channels: dict[str, grpc.Channel] = {}

        if stubs is None:
            self._stubs = {}
            for target in self.targets:
                channel = grpc.insecure_channel(target.address)
                self._channels[target.name] = channel
                self._stubs[target.name] = monitor_pb2_grpc.NodeExporterStub(channel)
        else:
            missing = {target.name for target in self.targets} - set(stubs)
            if missing:
                self._executor.shutdown(wait=False, cancel_futures=True)
                raise ValueError(f"Missing RPC stubs for: {', '.join(sorted(missing))}")
            self._stubs = {target.name: stubs[target.name] for target in self.targets}

        self._states = {
            target.name: {
                "name": target.name,
                "target": target.address,
                "status": "waiting",
                "metrics": None,
                "last_seen_unix_ms": None,
                "checked_at_unix_ms": None,
                "error": None,
                "history": deque(maxlen=self.history_size),
            }
            for target in self.targets
        }

    def _fetch(self, target: NodeTarget):
        request = monitor_pb2.MetricsRequest(requester="main-monitor")
        return self._stubs[target.name].GetMetrics(request, timeout=self.rpc_timeout)

    @staticmethod
    def _validated_metrics(reply, received_at_ms: int) -> dict[str, float | int]:
        metrics: dict[str, float | int] = {
            "cpu_percent": float(reply.cpu_percent),
            "memory_used_mb": float(reply.memory_used_mb),
            "memory_total_mb": float(reply.memory_total_mb),
            "memory_percent": float(reply.memory_percent),
            "net_rx_kbps": float(reply.net_rx_kbps),
            "net_tx_kbps": float(reply.net_tx_kbps),
            "sampled_at_unix_ms": int(reply.sampled_at_unix_ms or received_at_ms),
        }
        for name, value in metrics.items():
            if name != "sampled_at_unix_ms" and not math.isfinite(float(value)):
                raise ValueError(f"Exporter returned a non-finite {name}")
        if not 0 <= metrics["cpu_percent"] <= 100:
            raise ValueError("Exporter returned cpu_percent outside 0..100")
        if metrics["memory_used_mb"] < 0 or metrics["memory_total_mb"] <= 0:
            raise ValueError("Exporter returned invalid memory values")
        if not 0 <= metrics["memory_percent"] <= 100:
            raise ValueError("Exporter returned memory_percent outside 0..100")
        if metrics["net_rx_kbps"] < 0 or metrics["net_tx_kbps"] < 0:
            raise ValueError("Exporter returned a negative network rate")
        return metrics

    @staticmethod
    def _error_message(error: Exception) -> str:
        if isinstance(error, grpc.RpcError):
            try:
                code = error.code()
                detail = error.details()
                if code is not None:
                    return f"{code.name}: {detail or 'RPC failed'}"[:240]
            except Exception:
                pass
        return f"{type(error).__name__}: {error}"[:240]

    def _record_success(self, target: NodeTarget, reply, checked_at_ms: int) -> None:
        metrics = self._validated_metrics(reply, checked_at_ms)
        state = self._states[target.name]
        history_point = {
            "sampled_at_unix_ms": metrics["sampled_at_unix_ms"],
            "cpu_percent": metrics["cpu_percent"],
            "memory_percent": metrics["memory_percent"],
            "net_rx_kbps": metrics["net_rx_kbps"],
            "net_tx_kbps": metrics["net_tx_kbps"],
        }
        with self._lock:
            state["status"] = "online"
            state["metrics"] = metrics
            state["last_seen_unix_ms"] = checked_at_ms
            state["checked_at_unix_ms"] = checked_at_ms
            state["error"] = None
            state["history"].append(history_point)

    def _record_failure(self, target: NodeTarget, error: Exception, checked_at_ms: int) -> None:
        message = self._error_message(error)
        LOGGER.warning("Could not collect metrics from %s (%s): %s", target.name, target.address, message)
        with self._lock:
            state = self._states[target.name]
            state["status"] = "offline"
            state["checked_at_unix_ms"] = checked_at_ms
            state["error"] = message
            # Preserve the last good sample so the dashboard can show stale data with an offline badge.

    def poll_once(self) -> None:
        if self._closed:
            raise RuntimeError("Monitor is closed")
        with self._poll_lock:
            futures = {
                self._executor.submit(self._fetch, target): target
                for target in self.targets
            }
            done, pending = wait(futures, timeout=self.rpc_timeout + 0.25)
            checked_at_ms = int(self._wall_time() * 1000)
            for future in done:
                target = futures[future]
                try:
                    reply = future.result()
                    self._record_success(target, reply, checked_at_ms)
                except Exception as error:
                    self._record_failure(target, error, checked_at_ms)
            for future in pending:
                target = futures[future]
                future.cancel()
                self._record_failure(
                    target,
                    TimeoutError(f"RPC exceeded {self.rpc_timeout + 0.25:.2f}s poll deadline"),
                    checked_at_ms,
                )

    def snapshot(self) -> dict[str, object]:
        with self._lock:
            nodes = []
            for target in self.targets:
                state = self._states[target.name]
                nodes.append({
                    "name": state["name"],
                    "target": state["target"],
                    "status": state["status"],
                    "metrics": dict(state["metrics"]) if state["metrics"] else None,
                    "last_seen_unix_ms": state["last_seen_unix_ms"],
                    "checked_at_unix_ms": state["checked_at_unix_ms"],
                    "error": state["error"],
                    "history": [dict(point) for point in state["history"]],
                })
        return {
            "nodes": nodes,
            "poll_interval_seconds": self.poll_interval,
            "rpc_timeout_seconds": self.rpc_timeout,
        }

    def start(self) -> None:
        if self._closed:
            raise RuntimeError("Monitor is closed")
        with self._lock:
            if self._poller and self._poller.is_alive():
                return
            self._stop_event.clear()
            self._poller = threading.Thread(
                target=self._poll_forever,
                name="monitor-poller",
                daemon=True,
            )
            self._poller.start()

    def _poll_forever(self) -> None:
        while not self._stop_event.is_set():
            cycle_started = self._monotonic()
            try:
                self.poll_once()
            except Exception:
                LOGGER.exception("Unexpected error in the monitor polling loop")
            remaining = self.poll_interval - (self._monotonic() - cycle_started)
            self._stop_event.wait(max(0.0, remaining))

    def close(self) -> None:
        if self._closed:
            return
        self._stop_event.set()
        poller = self._poller
        if poller and poller is not threading.current_thread():
            poller.join(timeout=self.rpc_timeout + self.poll_interval + 1.0)
        for channel in self._channels.values():
            channel.close()
        self._executor.shutdown(wait=True, cancel_futures=True)
        self._closed = True


def parse_targets(value: str) -> list[NodeTarget]:
    targets: list[NodeTarget] = []
    for item in value.split(","):
        item = item.strip()
        if not item:
            continue
        if "=" in item:
            name, address = (part.strip() for part in item.split("=", 1))
        else:
            address = item
            name = item.rsplit(":", 1)[0]
        if not name or not address or ":" not in address:
            raise ValueError(f"Invalid node target {item!r}; expected NAME=HOST:PORT")
        try:
            port = int(address.rsplit(":", 1)[1])
        except ValueError as error:
            raise ValueError(f"Invalid port in node target {item!r}") from error
        if not 1 <= port <= 65535:
            raise ValueError(f"Port must be between 1 and 65535 in node target {item!r}")
        targets.append(NodeTarget(name, address))
    if not targets:
        raise ValueError("MONITOR_TARGETS must contain at least one HOST:PORT target")
    names = [target.name for target in targets]
    if len(set(names)) != len(names):
        raise ValueError("MONITOR_TARGETS contains duplicate node names")
    return targets


def create_monitor_from_env() -> Monitor:
    target_text = os.getenv(
        "MONITOR_TARGETS",
        "node-01=node-01:9101,node-02=node-02:9102,node-03=node-03:9103",
    )
    return Monitor(
        parse_targets(target_text),
        rpc_timeout=float(os.getenv("RPC_TIMEOUT_SECONDS", "1.0")),
        poll_interval=float(os.getenv("POLL_INTERVAL_SECONDS", "2.0")),
        history_size=int(os.getenv("HISTORY_SIZE", "120")),
    )


def create_app(monitor: Monitor | None = None) -> Flask:
    monitor = monitor or create_monitor_from_env()
    app = Flask(__name__, template_folder="templates")
    app.config["MONITOR"] = monitor

    @app.get("/")
    def dashboard():
        return render_template("index.html")

    @app.get("/api/nodes")
    def nodes_api():
        return jsonify(monitor.snapshot())

    @app.get("/healthz")
    def healthz():
        snapshot = monitor.snapshot()
        return jsonify({"status": "ok", "configured_nodes": len(snapshot["nodes"])})

    return app


def main() -> None:
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    monitor = create_monitor_from_env()
    app = create_app(monitor)
    host = os.getenv("DASHBOARD_HOST", "0.0.0.0")
    port = int(os.getenv("DASHBOARD_PORT", "9000"))
    monitor.start()
    LOGGER.info("Dashboard listening on http://%s:%d", host, port)
    try:
        app.run(host=host, port=port, threaded=True, use_reloader=False)
    finally:
        monitor.close()


if __name__ == "__main__":
    main()
