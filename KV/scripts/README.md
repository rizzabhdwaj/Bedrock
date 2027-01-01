# Bedrock commands

Run commands from `KV/`.

`./scripts/run-instances.sh [START_PORT]`  
Build and start five nodes. Default ports are `8080`–`8084`. Press Ctrl+C to stop them.

`./scripts/kill-node.sh PORT`  
Stop one node.

`./scripts/kill-node.sh --all`  
Stop every running Bedrock node from this checkout.

`./scripts/start-node.sh PORT`  
Start a stopped node using the peer list of another running node.

`./scripts/pause-node.sh PORT`  
Pause one node process.

`./scripts/resume-node.sh PORT`  
Resume one paused node process.

`./scripts/chaos-test.sh`  
Run the k6 workload: seed 1,500 keys, churn with random PUT/DELETE requests, stop the current leader, then restart that node after a random 1–10 second outage. Requires k6 and a running five-node cluster.

`TARGET_KEYS=3000 VUS=30 CHAOS_DURATION=90s CHAOS_AFTER_SECONDS=25 ./scripts/chaos-test.sh`
Run the chaos workload with custom key count, VUs, duration, and leader-stop delay.

`./scripts/clear_bin.sh`  
Remove generated `node-*` files from `bin/`, keeping `.wal` and `.wal.meta` files.
