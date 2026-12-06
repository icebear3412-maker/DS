"""Read container-aware CPU, memory, and network metrics."""

from __future__ import annotations

import os
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Callable

import psutil


MIB = 1024 * 1024


@dataclass(frozen=True)
class MetricsSample:
    cpu_percent: float
    memory_used_mb: float
    memory_total_mb: float
    memory_percent: float
    net_rx_kbps: float
    net_tx_kbps: float
    sampled_at_unix_ms: int


class CgroupReader:
    """Read cgroup v2 or v1 counters when the process runs in a container."""

    def __init__(self, root: Path = Path("/sys/fs/cgroup")) -> None:
        self.root = root

    @staticmethod
    def _read_text(path: Path) -> str | None:
        try:
            return path.read_text(encoding="ascii").strip()
        except (OSError, UnicodeError):
            return None

    @staticmethod
    def _read_int(path: Path) -> int | None:
        value = CgroupReader._read_text(path)
        if value is None or value == "max":
            return None
        try:
            return int(value)
        except ValueError:
            return None

    def _first_int(self, paths: tuple[Path, ...]) -> int | None:
        for path in paths:
            value = self._read_int(path)
            if value is not None:
                return value
        return None

    def _cpu_capacity(self, fallback_count: int) -> float:
        cpu_max = self._read_text(self.root / "cpu.max")
        if cpu_max:
            pieces = cpu_max.split()
            if len(pieces) == 2 and pieces[0] != "max":
                try:
                    quota, period = int(pieces[0]), int(pieces[1])
                    if quota > 0 and period > 0:
                        return quota / period
                except ValueError:
                    pass

        quota = self._first_int((
            self.root / "cpu" / "cpu.cfs_quota_us",
            self.root / "cpu.cfs_quota_us",
        ))
        period = self._first_int((
            self.root / "cpu" / "cpu.cfs_period_us",
            self.root / "cpu.cfs_period_us",
        ))
        if quota is not None and period and quota > 0 and period > 0:
            return quota / period

        cpuset = self._read_text(self.root / "cpuset.cpus.effective")
        if cpuset is None:
            cpuset = self._read_text(self.root / "cpuset" / "cpuset.cpus")
        count = self._count_cpus(cpuset) if cpuset else 0
        return float(count or fallback_count or 1)

    @staticmethod
    def _count_cpus(value: str) -> int:
        count = 0
        try:
            for part in value.split(","):
                bounds = part.split("-", 1)
                start = int(bounds[0])
                end = int(bounds[1]) if len(bounds) == 2 else start
                if start < 0 or end < start:
                    return 0
                count += end - start + 1
            return count
        except ValueError:
            return 0

    def cpu_usage_and_capacity(self, fallback_count: int) -> tuple[float, float] | None:
        stat = self._read_text(self.root / "cpu.stat")
        if stat:
            values: dict[str, int] = {}
            for line in stat.splitlines():
                pieces = line.split()
                if len(pieces) == 2:
                    try:
                        values[pieces[0]] = int(pieces[1])
                    except ValueError:
                        continue
            usage_usec = values.get("usage_usec")
            if usage_usec is not None:
                return usage_usec / 1_000_000, self._cpu_capacity(fallback_count)

        usage_ns = self._first_int((
            self.root / "cpuacct" / "cpuacct.usage",
            self.root / "cpuacct.usage",
            self.root / "cpu" / "cpuacct.usage",
        ))
        if usage_ns is not None:
            return usage_ns / 1_000_000_000, self._cpu_capacity(fallback_count)
        return None

    def memory_usage_and_limit(self, host_total_bytes: int) -> tuple[int, int] | None:
        usage = self._first_int((
            self.root / "memory.current",
            self.root / "memory" / "memory.usage_in_bytes",
            self.root / "memory.usage_in_bytes",
        ))
        limit = self._first_int((
            self.root / "memory.max",
            self.root / "memory" / "memory.limit_in_bytes",
            self.root / "memory.limit_in_bytes",
        ))
        if usage is None:
            return None
        if limit is None or limit <= 0 or limit >= host_total_bytes:
            limit = host_total_bytes
        return min(usage, limit), limit


class SystemSampler:
    """Sample local process/container counters and turn them into point-in-time rates."""

    def __init__(
        self,
        node_name: str | None = None,
        *,
        cgroup_root: Path = Path("/sys/fs/cgroup"),
        psutil_module=psutil,
        monotonic: Callable[[], float] = time.monotonic,
        wall_time: Callable[[], float] = time.time,
    ) -> None:
        self.node_name = node_name or os.getenv("NODE_NAME", "node")
        self._cgroup = CgroupReader(cgroup_root)
        self._psutil = psutil_module
        self._monotonic = monotonic
        self._wall_time = wall_time
        self._lock = threading.Lock()
        self._previous_cpu: tuple[float, float, float] | None = None
        self._previous_network: tuple[int, int, float] | None = None

    def _memory(self) -> tuple[int, int]:
        host_total = int(self._psutil.virtual_memory().total)
        cgroup = self._cgroup.memory_usage_and_limit(host_total)
        if cgroup is not None:
            return cgroup
        memory = self._psutil.virtual_memory()
        return int(memory.used), int(memory.total)

    def _cpu_percent(self, now: float) -> float:
        cpu_count = int(self._psutil.cpu_count() or 1)
        cgroup = self._cgroup.cpu_usage_and_capacity(cpu_count)
        if cgroup is None:
            # Host-side runs have no cgroup CPU accounting; psutil provides a fallback.
            return max(0.0, min(100.0, float(self._psutil.cpu_percent(interval=None))))

        usage_seconds, capacity = cgroup
        previous = self._previous_cpu
        self._previous_cpu = (usage_seconds, capacity, now)
        if previous is None:
            return 0.0

        previous_usage, previous_capacity, previous_time = previous
        elapsed = now - previous_time
        if elapsed <= 0 or usage_seconds < previous_usage:
            return 0.0
        effective_capacity = min(capacity, previous_capacity)
        if effective_capacity <= 0:
            return 0.0
        percent = 100.0 * (usage_seconds - previous_usage) / elapsed / effective_capacity
        return max(0.0, min(100.0, percent))

    def _network_totals(self) -> tuple[int, int]:
        counters = self._psutil.net_io_counters(pernic=True) or {}
        receive = 0
        transmit = 0
        for name, counter in counters.items():
            if name.lower() in {"lo", "loopback"}:
                continue
            receive += int(counter.bytes_recv)
            transmit += int(counter.bytes_sent)
        return receive, transmit

    def _network_rates(self, now: float) -> tuple[float, float]:
        receive, transmit = self._network_totals()
        previous = self._previous_network
        self._previous_network = (receive, transmit, now)
        if previous is None:
            return 0.0, 0.0

        previous_receive, previous_transmit, previous_time = previous
        elapsed = now - previous_time
        if elapsed <= 0:
            return 0.0, 0.0
        receive_delta = max(0, receive - previous_receive)
        transmit_delta = max(0, transmit - previous_transmit)
        # Counters are bytes; convert to decimal kilobits per second.
        return receive_delta * 8 / elapsed / 1000, transmit_delta * 8 / elapsed / 1000

    def sample(self) -> MetricsSample:
        with self._lock:
            now = self._monotonic()
            used_bytes, total_bytes = self._memory()
            total_bytes = max(1, total_bytes)
            used_bytes = max(0, min(used_bytes, total_bytes))
            receive_kbps, transmit_kbps = self._network_rates(now)
            return MetricsSample(
                cpu_percent=self._cpu_percent(now),
                memory_used_mb=used_bytes / MIB,
                memory_total_mb=total_bytes / MIB,
                memory_percent=100.0 * used_bytes / total_bytes,
                net_rx_kbps=receive_kbps,
                net_tx_kbps=transmit_kbps,
                sampled_at_unix_ms=int(self._wall_time() * 1000),
            )
