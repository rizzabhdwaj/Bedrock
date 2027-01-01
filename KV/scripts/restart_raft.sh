#!/usr/bin/env bash
set -euo pipefail

script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)
kv_dir=$(cd -- "$script_dir/.." && pwd -P)

printf 'Stopping all Bedrock nodes...\n'
bash "$script_dir/kill-node.sh" --all

printf 'Clearing generated files from bin/\n'
bash "$script_dir/clear_bin.sh"

printf 'Starting five-node Raft cluster on ports 8080-8084...\n'
bash "$script_dir/run-instances.sh"

printf 'Cluster restarted successfully on ports 8080-8084.\n'