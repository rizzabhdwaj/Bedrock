#!/usr/bin/env bash
set -euo pipefail
source "$(dirname -- "${BASH_SOURCE[0]}")/node-process.sh"

if [[ ${1:-} == --all || ${1:-} == -a ]]; then
    if [[ $# != 1 ]]; then
        printf 'Usage: %s [--all | <node port>]\n' "$0" >&2
        exit 2
    fi
    mapfile -t nodes < <(find_nodes)
    if [[ ${#nodes[@]} == 0 ]]; then
        printf 'No Bedrock nodes are running.\n'
        exit 0
    fi
    pids=()
    for node in "${nodes[@]}"; do
        read -r pid port _ <<< "$node"
        kill -TERM "$pid"
        pids+=("$pid")
        printf 'Stopped node %s (PID %s).\n' "$port" "$pid"
    done
    for pid in "${pids[@]}"; do
        for ((i = 0; i < 40; i++)); do
            kill -0 "$pid" 2>/dev/null || break
            sleep 0.05
        done
        if kill -0 "$pid" 2>/dev/null; then
            kill -KILL "$pid" 2>/dev/null || true
        fi
    done
    exit 0
fi

node_port_arg "$@"
node_stop "$port"
