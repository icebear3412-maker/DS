import grpc

from proto import monitor_pb2
from server.monitor_server import Monitor, NodeTarget, create_app


class ReadyStub:
    def GetMetrics(self, request, timeout):
        assert request.requester == "main-monitor"
        return monitor_pb2.MetricsReply(
            node_name="node-01",
            cpu_percent=12.5,
            memory_used_mb=48.0,
            memory_total_mb=192.0,
            memory_percent=25.0,
            net_rx_kbps=1.0,
            net_tx_kbps=2.0,
            sampled_at_unix_ms=1_800_000_000_000,
        )


def test_dashboard_and_api_return_node_state() -> None:
    monitor = Monitor(
        [NodeTarget("node-01", "node-01:9101")],
        stubs={"node-01": ReadyStub()},
    )
    try:
        monitor.poll_once()
        client = create_app(monitor).test_client()

        page = client.get("/")
        api = client.get("/api/nodes")
        health = client.get("/healthz")

        assert page.status_code == 200
        assert b"Resource Monitor" in page.data
        assert api.status_code == 200
        assert api.json["nodes"][0]["status"] == "online"
        assert api.json["nodes"][0]["metrics"]["cpu_percent"] == 12.5
        assert health.json == {"status": "ok", "configured_nodes": 1}
    finally:
        monitor.close()
