"""gRPC node exporter that samples container-aware CPU, memory, and network metrics."""

import os
import threading
import time
from concurrent import futures

import grpc
import psutil

import monitor_pb2
import monitor_pb2_grpc

NODE_NAME = os.getenv("NODE_NAME", "unknown-node")
RPC_PORT = int(os.getenv("RPC_PORT", "9101"))
MIB = 1024 * 1024


def _read_text(path: str) -> str | None:
    """Read and strip an ASCII/UTF-8 sysfs/cgroup file, returning None if unavailable."""
    try:
        with open(path, "r", encoding="utf-8") as f:
            return f.read().strip()
    except (OSError, UnicodeError):
        return None


def _read_int(path: str) -> int | None:
    """Parse an integer cgroup counter, treating 'max' or missing files as None."""
    raw = _read_text(path)
    if raw is None or raw == "max":
        return None
    try:
        return int(raw)
    except ValueError:
        return None


def _get_cgroup_cpu() -> tuple[float, float] | None:
    """Return (cumulative_cpu_seconds, cpu_quota_cores) from cgroup v2 or v1, or None."""
    # cgroup v2: cpu.stat tracks cumulative usage in microseconds; cpu.max holds quota/period.
    stat = _read_text("/sys/fs/cgroup/cpu.stat")
    if stat:
        for line in stat.splitlines():
            parts = line.split()
            if len(parts) == 2 and parts[0] == "usage_usec":
                try:
                    usage_sec = int(parts[1]) / 1_000_000.0
                except ValueError:
                    break
                capacity = float(psutil.cpu_count() or 1)
                cpu_max = _read_text("/sys/fs/cgroup/cpu.max")
                if cpu_max:
                    pieces = cpu_max.split()
                    if len(pieces) == 2 and pieces[0] != "max":
                        try:
                            quota, period = int(pieces[0]), int(pieces[1])
                            if quota > 0 and period > 0:
                                capacity = quota / period
                        except ValueError:
                            pass
                return usage_sec, capacity

    # cgroup v1 fallback
    usage_ns = _read_int("/sys/fs/cgroup/cpuacct/cpuacct.usage")
    if usage_ns is None:
        usage_ns = _read_int("/sys/fs/cgroup/cpu/cpuacct.usage")
    if usage_ns is not None:
        capacity = float(psutil.cpu_count() or 1)
        quota = _read_int("/sys/fs/cgroup/cpu/cpu.cfs_quota_us")
        period = _read_int("/sys/fs/cgroup/cpu/cpu.cfs_period_us")
        if quota is not None and period and quota > 0 and period > 0:
            capacity = quota / period
        return usage_ns / 1_000_000_000.0, capacity

    return None


def get_container_memory_mb() -> tuple[float, float, float]:
    """Read container memory usage and limit in MiB from Linux cgroups (v2 first, then v1)."""
    # cgroup v2
    used_bytes = _read_int("/sys/fs/cgroup/memory.current")
    total_bytes = _read_int("/sys/fs/cgroup/memory.max")
    if used_bytes is not None and total_bytes is not None and total_bytes > 0:
        used_bytes = min(max(0, used_bytes), total_bytes)
        used_mb = used_bytes / MIB
        total_mb = total_bytes / MIB
        pct = (used_bytes / total_bytes) * 100.0
        return round(used_mb, 2), round(total_mb, 2), round(pct, 2)

    # cgroup v1 fallback (values >= 2^60 indicate "unlimited" on v1)
    used_bytes = _read_int("/sys/fs/cgroup/memory/memory.usage_in_bytes")
    total_bytes = _read_int("/sys/fs/cgroup/memory/memory.limit_in_bytes")
    if used_bytes is not None and total_bytes is not None and 0 < total_bytes < (1 << 60):
        used_bytes = min(max(0, used_bytes), total_bytes)
        used_mb = used_bytes / MIB
        total_mb = total_bytes / MIB
        pct = (used_bytes / total_bytes) * 100.0
        return round(used_mb, 2), round(total_mb, 2), round(pct, 2)

    # Host fallback when running outside a memory-limited container
    vm = psutil.virtual_memory()
    return (
        round(vm.used / MIB, 2),
        round(vm.total / MIB, 2),
        round(vm.percent, 2),
    )


def _get_network_bytes() -> tuple[int, int]:
    """Sum rx/tx bytes across non-loopback interfaces (e.g., eth0)."""
    counters = psutil.net_io_counters(pernic=True) or {}
    rx = 0
    tx = 0
    for name, c in counters.items():
        if name.lower() in {"lo", "loopback"}:
            continue
        rx += int(c.bytes_recv)
        tx += int(c.bytes_sent)
    return rx, tx


class NodeExporterServicer(monitor_pb2_grpc.NodeExporterServicer):
    """Implements NodeExporter.GetMetrics with thread-safe delta calculations."""

    def __init__(self):
        self._lock = threading.Lock()
        psutil.cpu_percent(interval=None)
        # Store initial baselines so the first RPC computes deltas from startup.
        self._last_cpu = _get_cgroup_cpu()
        self._last_rx, self._last_tx = _get_network_bytes()
        self._last_time = time.monotonic()

    def _sample_cpu_percent(self, elapsed: float) -> float:
        """Compute CPU % relative to the container's CPU quota over elapsed seconds."""
        current = _get_cgroup_cpu()
        if current is None:
            return round(max(0.0, min(100.0, psutil.cpu_percent(interval=None))), 2)

        usage_sec, capacity = current
        prev = self._last_cpu
        self._last_cpu = current
        if prev is None or elapsed <= 0 or usage_sec < prev[0] or capacity <= 0:
            return 0.0
        pct = 100.0 * (usage_sec - prev[0]) / elapsed / min(capacity, prev[1])
        return round(max(0.0, min(100.0, pct)), 2)

    def GetMetrics(self, request, context):
        """Handle a GetMetrics gRPC request and return a point-in-time MetricsReply."""
        try:
            with self._lock:
                now = time.monotonic()
                elapsed = max(now - self._last_time, 0.001)

                cpu_pct = self._sample_cpu_percent(elapsed)
                mem_used, mem_total, mem_pct = get_container_memory_mb()

                # Convert byte-counter deltas into decimal kilobits per second (Kbit/s).
                rx, tx = _get_network_bytes()
                rx_delta = max(0, rx - self._last_rx)
                tx_delta = max(0, tx - self._last_tx)
                rx_kbps = round((rx_delta * 8.0 / 1000.0) / elapsed, 2)
                tx_kbps = round((tx_delta * 8.0 / 1000.0) / elapsed, 2)

                self._last_rx = rx
                self._last_tx = tx
                self._last_time = now

            return monitor_pb2.MetricsReply(
                node_name=NODE_NAME,
                cpu_percent=cpu_pct,
                memory_used_mb=mem_used,
                memory_total_mb=mem_total,
                memory_percent=mem_pct,
                net_rx_kbps=rx_kbps,
                net_tx_kbps=tx_kbps,
            )
        except Exception as exc:
            print(f"[{NODE_NAME}] Metrics sampling failed: {exc}", flush=True)
            context.abort(grpc.StatusCode.INTERNAL, "metrics sampling failed")


def serve():
    """Start the gRPC server and block until termination."""
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=4))
    monitor_pb2_grpc.add_NodeExporterServicer_to_server(NodeExporterServicer(), server)
    server.add_insecure_port(f"[::]:{RPC_PORT}")
    server.start()
    print(f"[{NODE_NAME}] gRPC NodeExporter listening on port {RPC_PORT}", flush=True)
    server.wait_for_termination()


if __name__ == "__main__":
    serve()
