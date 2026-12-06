"""gRPC server that exposes resource metrics for one monitored node."""

from __future__ import annotations

import logging
import os
from concurrent import futures

import grpc

from exporter.metrics import SystemSampler
from proto import monitor_pb2, monitor_pb2_grpc


LOGGER = logging.getLogger("resource_exporter")


class NodeExporter(monitor_pb2_grpc.NodeExporterServicer):
    def __init__(self, node_name: str, sampler: SystemSampler | None = None) -> None:
        self.node_name = node_name
        self.sampler = sampler or SystemSampler(node_name)

    def GetMetrics(self, request, context):  # gRPC method name follows the proto API.
        try:
            sample = self.sampler.sample()
            return monitor_pb2.MetricsReply(
                node_name=self.node_name,
                cpu_percent=sample.cpu_percent,
                memory_used_mb=sample.memory_used_mb,
                memory_total_mb=sample.memory_total_mb,
                memory_percent=sample.memory_percent,
                net_rx_kbps=sample.net_rx_kbps,
                net_tx_kbps=sample.net_tx_kbps,
                sampled_at_unix_ms=sample.sampled_at_unix_ms,
            )
        except Exception as exc:  # Return a transport-level error; the monitor marks this node unavailable.
            LOGGER.exception("Metrics sampling failed for %s", self.node_name)
            context.abort(grpc.StatusCode.INTERNAL, "metrics sampling failed")


def create_server(
    node_name: str,
    host: str,
    port: int,
    *,
    sampler: SystemSampler | None = None,
    max_workers: int = 4,
) -> tuple[grpc.Server, int]:
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=max_workers))
    monitor_pb2_grpc.add_NodeExporterServicer_to_server(
        NodeExporter(node_name, sampler), server
    )
    bound_port = server.add_insecure_port(f"{host}:{port}")
    if bound_port == 0:
        raise RuntimeError(f"Could not bind gRPC server to {host}:{port}")
    return server, bound_port


def main() -> None:
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    node_name = os.getenv("NODE_NAME", "node")
    host = os.getenv("RPC_HOST", "0.0.0.0")
    port = int(os.getenv("RPC_PORT", "9101"))
    server, bound_port = create_server(node_name, host, port)
    server.start()
    LOGGER.info("Exporter %s listening on %s:%d", node_name, host, bound_port)
    try:
        server.wait_for_termination()
    except KeyboardInterrupt:
        LOGGER.info("Stopping exporter %s", node_name)
        server.stop(grace=5).wait()


if __name__ == "__main__":
    main()
