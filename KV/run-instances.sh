#!/usr/bin/env bash
set -euo pipefail

start_port=${1:-8080}
if [[ $# -gt 1 || ! $start_port =~ ^[0-9]{1,5}$ ]] ||
   (( 10#$start_port < 1 || 10#$start_port > 65531 )); then
    printf 'Usage: %s [starting port between 1 and 65531]\n' "$0" >&2
    exit 2
fi
start_port=$((10#$start_port))

source "$(dirname -- "${BASH_SOURCE[0]}")/node-process.sh"
cd -- "$kv_dir"
make build-server BIN_DIR=bin

started_ports=()
cleanup() {
    for port in "${started_ports[@]}"; do
        node_stop "$port" "$peers" 2>/dev/null || true
    done
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

peers="$start_port,$((start_port + 1)),$((start_port + 2)),$((start_port + 3)),$((start_port + 4))"
for ((port = start_port; port < start_port + 5; port++)); do
    node_start "$port" "$peers"
    started_ports+=("$port")
done

# Keep the launcher alive while any managed node (including a restart) is up.
while true; do
    running=false
    for port in "${started_ports[@]}"; do
        if read -r pid saved_peers < "$kv_dir/bin/node-$port.state" &&
            [[ $saved_peers == "$peers" ]] && node_is_running "$pid" "$port" "$peers"; then
            running=true
            break
        fi
    done
    if ! "$running"; then break; fi
    sleep 1 &
    wait "$!"
done
