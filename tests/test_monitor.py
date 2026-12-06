import grpc
import pytest

from proto import monitor_pb2
from server.monitor_server import Monitor, NodeTarget, parse_targets


def reply(node_name="node-01", *, sampled_at=1_800_000_000_000, cpu=25.0):
    return monitor_pb2.MetricsReply(
        node_name=node_name,
        cpu_percent=cpu,
        memory_used_mb=64.0,
        memory_total_mb=192.0,
        memory_percent=100.0 / 3.0,
        net_rx_kbps=15.0,
        net_tx_kbps=5.0,
        sampled_at_unix_ms=sampled_at,
    )


class SequenceStub:
    def __init__(self, *results):
        self.results = list(results)
        self.timeouts = []

    def GetMetrics(self, request, timeout):
        assert request.requester == "main-monitor"
        self.timeouts.append(timeout)
        result = self.results.pop(0)
        if isinstance(result, Exception):
            raise result
        return result


class RpcFailure(grpc.RpcError):
    def code(self):
        return grpc.StatusCode.UNAVAILABLE

    def details(self):
        return "node is down"


def test_parse_targets_supports_named_services_and_rejects_invalid_ports() -> None:
    targets = parse_targets("node-01=node-01:9101, node-02:9102")

    assert targets == [
        NodeTarget("node-01", "node-01:9101"),
        NodeTarget("node-02", "node-02:9102"),
    ]
    with pytest.raises(ValueError, match="Invalid port"):
        parse_targets("node-01:zero")


def test_poll_once_updates_online_state_and_respects_rpc_deadline() -> None:
    stub = SequenceStub(reply())
    monitor = Monitor(
        [NodeTarget("node-01", "node-01:9101")],
        stubs={"node-01": stub},
        rpc_timeout=0.4,
        wall_time=lambda: 1_800_000_001.0,
    )
    try:
        monitor.poll_once()
        snapshot = monitor.snapshot()
    finally:
        monitor.close()

    node = snapshot["nodes"][0]
    assert node["status"] == "online"
    assert node["metrics"]["cpu_percent"] == 25.0
    assert node["last_seen_unix_ms"] == 1_800_000_001_000
    assert len(node["history"]) == 1
    assert stub.timeouts == [0.4]


def test_failed_node_is_marked_offline_and_keeps_last_good_metrics() -> None:
    stub = SequenceStub(reply(), RpcFailure())
    monitor = Monitor(
        [NodeTarget("node-01", "node-01:9101")],
        stubs={"node-01": stub},
        wall_time=lambda: 1_800_000_001.0,
    )
    try:
        monitor.poll_once()
        monitor.poll_once()
        node = monitor.snapshot()["nodes"][0]
    finally:
        monitor.close()

    assert node["status"] == "offline"
    assert node["metrics"]["memory_total_mb"] == 192.0
    assert len(node["history"]) == 1
    assert node["error"] == "UNAVAILABLE: node is down"


def test_invalid_metrics_are_not_exposed_as_online_data() -> None:
    stub = SequenceStub(reply(cpu=101.0))
    monitor = Monitor(
        [NodeTarget("node-01", "node-01:9101")],
        stubs={"node-01": stub},
    )
    try:
        monitor.poll_once()
        node = monitor.snapshot()["nodes"][0]
    finally:
        monitor.close()

    assert node["status"] == "offline"
    assert node["metrics"] is None
    assert "cpu_percent outside" in node["error"]


def test_history_is_bounded() -> None:
    stub = SequenceStub(reply(sampled_at=1), reply(sampled_at=2), reply(sampled_at=3))
    monitor = Monitor(
        [NodeTarget("node-01", "node-01:9101")],
        stubs={"node-01": stub},
        history_size=2,
    )
    try:
        monitor.poll_once()
        monitor.poll_once()
        monitor.poll_once()
        history = monitor.snapshot()["nodes"][0]["history"]
    finally:
        monitor.close()

    assert len(history) == 2
    assert [point["sampled_at_unix_ms"] for point in history] == [2, 3]
