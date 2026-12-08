#!/usr/bin/env bash
set -euo pipefail

start_port=${1:-8080}
if [[ $# -gt 1 || ! $start_port =~ ^[0-9]{1,5}$ ]] ||
   (( 10#$start_port < 1 || 10#$start_port > 65531 )); then
    printf 'Usage: %s [starting port between 1 and 65531]\n' "$0" >&2
    exit 2
fi
start_port=$((10#$start_port))

cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
make build-server BIN_DIR=bin

pids=()
cleanup() {
    if ((${#pids[@]})); then
        kill "${pids[@]}" 2>/dev/null || true
        wait "${pids[@]}" 2>/dev/null || true
    fi
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

peers="$start_port,$((start_port + 1)),$((start_port + 2)),$((start_port + 3)),$((start_port + 4))"
for ((port = start_port; port < start_port + 5; port++)); do
    bin/bedrock -port "$port" -peers "$peers" &
    pids+=("$!")
done

# Keep the remaining nodes running if the leader exits.
wait
