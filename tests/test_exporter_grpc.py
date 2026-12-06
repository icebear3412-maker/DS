from dataclasses import dataclass

import grpc
import pytest

from exporter.exporter import create_server
from proto import monitor_pb2, monitor_pb2_grpc


@dataclass
class FixedSample:
    cpu_percent: float = 17.5
    memory_used_mb: float = 32.0
    memory_total_mb: float = 192.0
    memory_percent: float = 16.6667
    net_rx_kbps: float = 1.25
    net_tx_kbps: float = 2.5
    sampled_at_unix_ms: int = 1_800_000_000_123


class FixedSampler:
    def sample(self):
        return FixedSample()


class FailingSampler:
    def sample(self):
        raise RuntimeError("simulated sensor failure")


def call_metrics(sampler):
    server, port = create_server("node-test", "127.0.0.1", 0, sampler=sampler)
    server.start()
    channel = grpc.insecure_channel(f"127.0.0.1:{port}")
    try:
        grpc.channel_ready_future(channel).result(timeout=2)
        stub = monitor_pb2_grpc.NodeExporterStub(channel)
        return stub.GetMetrics(monitor_pb2.MetricsRequest(requester="unit-test"), timeout=2)
    finally:
        channel.close()
        server.stop(grace=0).wait()


def test_get_metrics_returns_sample_over_grpc() -> None:
    reply = call_metrics(FixedSampler())

    assert reply.node_name == "node-test"
    assert reply.cpu_percent == 17.5
    assert reply.memory_total_mb == 192.0
    assert reply.net_rx_kbps == 1.25
    assert reply.sampled_at_unix_ms == 1_800_000_000_123


def test_sampling_error_is_a_grpc_internal_status() -> None:
    server, port = create_server("node-test", "127.0.0.1", 0, sampler=FailingSampler())
    server.start()
    channel = grpc.insecure_channel(f"127.0.0.1:{port}")
    try:
        grpc.channel_ready_future(channel).result(timeout=2)
        stub = monitor_pb2_grpc.NodeExporterStub(channel)
        with pytest.raises(grpc.RpcError) as error:
            stub.GetMetrics(monitor_pb2.MetricsRequest(requester="unit-test"), timeout=2)
        assert error.value.code() == grpc.StatusCode.INTERNAL
    finally:
        channel.close()
        server.stop(grace=0).wait()
