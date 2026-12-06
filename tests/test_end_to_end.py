from dataclasses import dataclass

import grpc

from exporter.exporter import create_server
from server.monitor_server import Monitor, NodeTarget, create_app


@dataclass
class Sample:
    cpu_percent: float
    memory_used_mb: float = 64.0
    memory_total_mb: float = 192.0
    memory_percent: float = 100.0 / 3.0
    net_rx_kbps: float = 10.0
    net_tx_kbps: float = 20.0
    sampled_at_unix_ms: int = 1_800_000_000_000


class FixedSampler:
    def __init__(self, cpu_percent):
        self.value = Sample(cpu_percent)

    def sample(self):
        return self.value


def test_three_exporters_poll_through_real_grpc_and_appear_in_dashboard() -> None:
    exporters = []
    targets = []
    channels = []
    try:
        for index, cpu in enumerate((10.0, 25.0, 50.0), start=1):
            name = f"node-0{index}"
            server, port = create_server(
                name, "127.0.0.1", 0, sampler=FixedSampler(cpu)
            )
            server.start()
            exporters.append(server)
            targets.append(NodeTarget(name, f"127.0.0.1:{port}"))
            channel = grpc.insecure_channel(f"127.0.0.1:{port}")
            grpc.channel_ready_future(channel).result(timeout=2)
            channels.append(channel)

        monitor = Monitor(targets, rpc_timeout=1.0, poll_interval=1.0)
        try:
            monitor.poll_once()
            nodes = monitor.snapshot()["nodes"]
            response = create_app(monitor).test_client().get("/api/nodes")

            assert response.status_code == 200
            assert [node["status"] for node in nodes] == ["online"] * 3
            assert [node["metrics"]["cpu_percent"] for node in nodes] == [10.0, 25.0, 50.0]
            assert response.json["nodes"][2]["metrics"]["net_rx_kbps"] == 10.0
        finally:
            monitor.close()
    finally:
        for channel in channels:
            channel.close()
        for server in exporters:
            server.stop(grace=0).wait()
