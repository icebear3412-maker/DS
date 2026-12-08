# Distributed Resource Monitor

A small gRPC-based resource monitoring system for one monitor and three data nodes. Each node runs an exporter that returns a point-in-time sample when the monitor requests it. The monitor polls nodes concurrently and serves a dashboard and JSON API.

## Architecture

- `proto/monitor.proto` defines the request and response contract. Python gRPC stubs are generated from it when the Docker image is built.
- `exporter/` samples CPU, memory, and network rates, then exposes `NodeExporter.GetMetrics` over gRPC.
- `server/` polls configured exporters with deadlines, validates replies, retains a bounded in-memory history, and serves the dashboard.
- `docker-compose.yml` starts one monitor and three resource-limited node containers on a private bridge network. Only the dashboard is published to the host.

The monitor is the RPC client and each node exporter is an RPC server. The node containers are independent monitored data nodes; their reported values describe the resources visible to each container.

## Run with Docker Compose

Install Docker Desktop with the Compose plugin, then run from this directory:

```powershell
docker compose up --build
```

Open [http://localhost:9000](http://localhost:9000). The JSON snapshot is available at `/api/nodes`; `/healthz` reports whether the web process is responding. Stop the foreground stack with Ctrl+C, then remove its containers and network with:

```powershell
docker compose down
```

The three exporters listen on ports 9101, 9102, and 9103 inside the Compose network. They do not need host port mappings for monitor-to-node RPC traffic.

## Demonstrate live resource changes

With the Compose stack running, leave the dashboard open and run this in another terminal:

```powershell
docker compose exec node-01 python scripts/resource_load.py --duration 30 --memory-mb 64
```

For about 30 seconds, `node-01` will use CPU and hold an additional 64 MiB of memory; the dashboard should show its CPU and memory values rise. This helper runs only in the selected node; background CPU readings on other nodes may still fluctuate. The helper is capped at 120 seconds and 96 MiB, within `node-01`'s 192 MiB container limit. Stop it with Ctrl+C, or let it finish automatically.

## Run locally for development

Requires Python 3.12. In PowerShell:

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements-dev.txt
python -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. proto/monitor.proto
```

Start each exporter in a separate terminal:

```powershell
$env:NODE_NAME = "node-01"; $env:RPC_PORT = "9101"; python -m exporter.exporter
$env:NODE_NAME = "node-02"; $env:RPC_PORT = "9102"; python -m exporter.exporter
$env:NODE_NAME = "node-03"; $env:RPC_PORT = "9103"; python -m exporter.exporter
```

Start the dashboard in another terminal:

```powershell
$env:MONITOR_TARGETS = "node-01=127.0.0.1:9101,node-02=127.0.0.1:9102,node-03=127.0.0.1:9103"
python -m server.monitor_server
```

Run the automated checks with `python -m pytest -q`.

## Metrics and configuration

- CPU is a percentage of the container's CPU quota when cgroup quota data is available; otherwise the exporter reports host CPU utilization.
- Memory used and total are MiB. The proto field names retain the original `_mb` suffix.
- Network receive and transmit rates are decimal Kbit/s, calculated from byte-counter deltas. The first sample establishes the baseline and reports zero rates.
- The dashboard refreshes on a short interval and keeps up to 120 successful samples per node in memory by default. History is not persisted after restart.
- An unreachable node is marked offline; its last successful sample remains visible with an error and timestamp.

Environment variables:

| Variable | Default | Purpose |
| --- | --- | --- |
| `MONITOR_TARGETS` | Three Compose service targets | Comma-separated `NAME=HOST:PORT` gRPC endpoints |
| `RPC_TIMEOUT_SECONDS` | `1.0` | Deadline for each node RPC |
| `POLL_INTERVAL_SECONDS` | `2.0` | Delay between polling cycles |
| `HISTORY_SIZE` | `120` | Maximum retained samples per node |
| `DASHBOARD_HOST` / `DASHBOARD_PORT` | `0.0.0.0` / `9000` | Web server bind address and port |
| `NODE_NAME` | `node` | Exporter identity |
| `RPC_HOST` / `RPC_PORT` | `0.0.0.0` / `9101` | Exporter gRPC bind address and port |

## Course concepts applied

The RPC interface and generated stubs follow the request/response model from the communication practical. Explicit deadlines and offline status account for delays and node failures. Container isolation and CPU/memory limits make the three monitored nodes distinct. The TCP practical's byte-counter and binary-safe measurement ideas inform network-rate handling, while MPI, MapReduce, and distributed-file-system materials describe separate batch or storage patterns that are not needed in a live metrics polling path.
