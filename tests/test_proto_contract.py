from proto import monitor_pb2


def test_metrics_reply_round_trips_all_fields() -> None:
    original = monitor_pb2.MetricsReply(
        node_name="node-01",
        cpu_percent=37.5,
        memory_used_mb=80.0,
        memory_total_mb=192.0,
        memory_percent=41.6667,
        net_rx_kbps=12.5,
        net_tx_kbps=6.25,
        sampled_at_unix_ms=1_800_000_000_000,
    )

    decoded = monitor_pb2.MetricsReply.FromString(original.SerializeToString())

    assert decoded == original
    assert decoded.sampled_at_unix_ms == 1_800_000_000_000


def test_request_round_trips_requester() -> None:
    original = monitor_pb2.MetricsRequest(requester="main-monitor")

    decoded = monitor_pb2.MetricsRequest.FromString(original.SerializeToString())

    assert decoded.requester == "main-monitor"
