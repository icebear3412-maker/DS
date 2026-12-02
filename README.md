1. Application used
- Prometheus: pull cpu, memory and network info from node
- Grafana: connect to Prometheus to turn data into easy to read chart and stuff
- Node exporter: simulate 3 Linux machines, each has their own resource limit, modify in docker compose file
- All of this run on docker 

2. Download
- git clone 
- docker compose pull
- docker compose up --build
- After run that, open another terminal and check via: docker compose ps
- Check Prometheus: http://localhost:9090/targets, should only show 1 target since we haven't config it yet
- Check Grafana: http://localhost:3000

3. WHAT NEED TO DO
- Config Prometheus to read data from 3 node 
- Config Grafana to read from Prometheus

node 01:9101
node 02:9102
node 03:9103
