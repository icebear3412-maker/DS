1. Application used
- Main Monitor Server (server/monitor_server.py): Sends RPC requests to all 3 data nodes to collect their CPU, memory, and network bandwidth stats, and displays them on port 9000 
- Node Exporter (exporter/exporter.py): Runs on 3 simulated Linux nodes (node-01, node-02, node-03), each with its own resource limit and RPC port, reporting hardware info whenever the main server requests it.
- Docker: Runs the main server and all 3 data nodes inside isolated containers connected via rpc-monitor-net.

2. WHAT NEED TO DO
- Set up a monitor connect to each node "monitor_server.py" 
- Set up a reporter inside each node to return info when monitor ask "exporter.py"
- Set up RPC connection with uniform format message "monitor.proto"

-node 01: 9101
-node 02: 9102
-node 03: 9103
-monitor dashboard: http://localhost:9000


DS/
--docker-compose.yml                   
--exporter/          
  --exporter.py
--server/           
  --monitor_server.py
--proto/
  --monitor.proto
