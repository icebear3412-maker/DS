1. Build & Start / Stop
- Build and start all 4 containers 
docker compose up --build

- Check container status & healthchecks
docker compose ps

- Stop and remove containers + network
docker compose down


2. Check Dashboard, API & Healthcheck
- Open dashboard in browser: http://127.0.0.1:9000

- Check /healthz
Invoke-RestMethod http://127.0.0.1:9000/healthz

- Check /api/metrics JSON
Invoke-RestMethod http://127.0.0.1:9000/api/metrics | ConvertTo-Json -Depth 4


3. Stress CPU on a Node 
- /node-01 (0.25 CPU limit)
docker exec node-01 python -c "import time; end=time.time()+15; all(time.time()<end for _ in iter(int, 1))"


4. Stress Memory on a Node

- /node-01 (~80 MiB of 192M)
docker exec node-01 python -c "import time; b=bytearray(80*1024*1024); b[::4096]=b'x'*len(b[::4096]); time.sleep(15)"

- /node-02 (~120 MiB of 256M)
docker exec node-02 python -c "import time; b=bytearray(120*1024*1024); b[::4096]=b'x'*len(b[::4096]); time.sleep(15)"

- /node-03 (~180 MiB of 384M)
docker exec node-03 python -c "import time; b=bytearray(180*1024*1024); b[::4096]=b'x'*len(b[::4096]); time.sleep(15)"


5. Generate Network Traffic ('eth0' Rx/Tx, 10 seconds)
- /node-01
docker exec node-01 python -c "import time, urllib.request; end=time.time()+10; all(urllib.request.urlopen('http://main-monitor:9000/api/metrics').read() and time.time()<end for _ in iter(int, 1))"

- /node-02 
docker exec node-02 python -c "import time, urllib.request; end=time.time()+10; all(urllib.request.urlopen('http://main-monitor:9000/api/metrics').read() and time.time()<end for _ in iter(int, 1))"

- /node-03 
docker exec node-03 python -c "import time, urllib.request; end=time.time()+10; all(urllib.request.urlopen('http://main-monitor:9000/api/metrics').read() and time.time()<end for _ in iter(int, 1))"


6. Test Node Failure & Recovery
- Simulate node-02 going offline (dashboard shows OFFLINE / UNAVAILABLE)
docker stop node-02

- Bring node-02 back online (dashboard returns to ONLINE within ~2s)
docker start node-02


7. Test gRPC Directly from 'main-monitor'

docker exec main-monitor python -c "import grpc; from monitor import monitor_pb2, monitor_pb2_grpc; ch=grpc.insecure_channel('node-01:9101'); stub=monitor_pb2_grpc.NodeExporterStub(ch); print(stub.GetMetrics(monitor_pb2.MetricsRequest(requester='cli-test'), timeout=2))"
