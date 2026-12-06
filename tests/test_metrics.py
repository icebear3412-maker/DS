from pathlib import Path

import pytest

from exporter.metrics import CgroupReader, SystemSampler


class FakePsutil:
    def __init__(self, *, network=None, used=10, total=100, cpu_percent=0):
        self.network = network or {"eth0": Counter(0, 0), "lo": Counter(999, 999)}
        self.used = used
        self.total = total
        self.cpu = cpu_percent

    def virtual_memory(self):
        return Memory(self.used, self.total)

    def cpu_count(self):
        return 8

    def cpu_percent(self, interval=None):
        assert interval is None
        return self.cpu

    def net_io_counters(self, pernic=False):
        assert pernic is True
        return self.network


class Counter:
    def __init__(self, bytes_recv, bytes_sent):
        self.bytes_recv = bytes_recv
        self.bytes_sent = bytes_sent


class Memory:
    def __init__(self, used, total):
        self.used = used
        self.total = total


def write(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content, encoding="ascii")


def test_v2_cgroup_cpu_memory_and_network_metrics(tmp_path: Path) -> None:
    write(tmp_path / "cpu.stat", "usage_usec 0\nuser_usec 0\nsystem_usec 0\n")
    write(tmp_path / "cpu.max", "25000 100000\n")  # 0.25 CPU
    write(tmp_path / "memory.current", str(80 * 1024 * 1024))
    write(tmp_path / "memory.max", str(192 * 1024 * 1024))
    fake = FakePsutil(total=8 * 1024 * 1024 * 1024)
    monotonic = [10.0]
    wall_time = [1_800_000_000.0]
    sampler = SystemSampler(
        "node-01",
        cgroup_root=tmp_path,
        psutil_module=fake,
        monotonic=lambda: monotonic[0],
        wall_time=lambda: wall_time[0],
    )

    first = sampler.sample()
    assert first.cpu_percent == 0.0
    assert first.memory_used_mb == 80.0
    assert first.memory_total_mb == 192.0
    assert first.net_rx_kbps == 0.0
    assert first.net_tx_kbps == 0.0

    monotonic[0] = 11.0
    wall_time[0] += 1.0
    write(tmp_path / "cpu.stat", "usage_usec 50000\nuser_usec 40000\nsystem_usec 10000\n")
    fake.network = {"eth0": Counter(125000, 62500), "lo": Counter(1998, 1998)}
    second = sampler.sample()

    assert second.cpu_percent == pytest.approx(20.0)
    assert second.memory_percent == pytest.approx(100.0 * 80 / 192)
    assert second.net_rx_kbps == pytest.approx(1000.0)
    assert second.net_tx_kbps == pytest.approx(500.0)
    assert second.sampled_at_unix_ms == 1_800_000_001_000


def test_v1_cgroup_cpu_and_memory_paths(tmp_path: Path) -> None:
    write(tmp_path / "cpuacct" / "cpuacct.usage", "1000000000")
    write(tmp_path / "cpu" / "cpu.cfs_quota_us", "50000")
    write(tmp_path / "cpu" / "cpu.cfs_period_us", "100000")
    write(tmp_path / "memory" / "memory.usage_in_bytes", "52428800")
    write(tmp_path / "memory" / "memory.limit_in_bytes", "201326592")

    reader = CgroupReader(tmp_path)

    assert reader.cpu_usage_and_capacity(8) == (1.0, 0.5)
    assert reader.memory_usage_and_limit(8 * 1024 * 1024 * 1024) == (
        50 * 1024 * 1024,
        192 * 1024 * 1024,
    )


def test_host_fallback_uses_psutil_and_first_network_sample_is_zero(tmp_path: Path) -> None:
    fake = FakePsutil(cpu_percent=42.5, used=25, total=100)
    sampler = SystemSampler(
        "host-node",
        cgroup_root=tmp_path,
        psutil_module=fake,
        monotonic=lambda: 1.0,
        wall_time=lambda: 1_700_000_000.0,
    )

    sample = sampler.sample()

    assert sample.cpu_percent == 42.5
    assert sample.memory_used_mb == pytest.approx(25 / (1024 * 1024))
    assert sample.memory_total_mb == pytest.approx(100 / (1024 * 1024))
    assert sample.net_rx_kbps == 0.0
    assert sample.net_tx_kbps == 0.0
