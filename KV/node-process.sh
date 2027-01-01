#!/usr/bin/env bash
# Shared process management for the local cluster scripts (Linux).
kv_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)
node_bin="$kv_dir/bin/bedrock"

node_peers() {
    local pid=$1 port=$2 executable
    local -a args=()
    [[ $pid =~ ^[1-9][0-9]*$ && -O /proc/$pid ]] || return 1
    executable=$(readlink "/proc/$pid/exe" 2>/dev/null) || return 1
    [[ ${executable% (deleted)} == "$node_bin" ]] || return 1
    mapfile -d '' -t args 2>/dev/null < "/proc/$pid/cmdline" || return 1
    [[ ${#args[@]} == 5 && ${args[1]} == -port && ${args[2]} == "$port" &&
       ${args[3]} == -peers && -n ${args[4]} ]] || return 1
    printf '%s\n' "${args[4]}"
}

node_is_running() {
    local peers
    peers=$(node_peers "$1" "$2") && [[ $peers == "$3" ]]
}

# Older launchers did not record PIDs. Only adopt a process running this
# checkout's Bedrock binary with the requested port and explicit peer list.
find_node() {
    local pid peers
    while read -r pid; do
        if peers=$(node_peers "$pid" "$1"); then
            printf '%s %s\n' "$pid" "$peers"
            return 0
        fi
    done < <(pgrep -u "$EUID" -x bedrock)
    return 1
}

node_start() (
    local port=$1 requested_peers=${2:-} pid=0 peers='' i
    peers=${2:-}
    if [[ -z $peers ]]; then
        printf 'No saved cluster membership for node %s. Start the cluster with run-instances.sh first.\n' "$port" >&2
        return 1
    fi
    cd -- "$kv_dir/bin" || return 1
    nohup "$node_bin" -port "$port" -peers "$peers" </dev/null >/dev/null 2>&1 &
    pid=$!
    for ((i = 0; i < 30; i++)); do
        if curl --noproxy '*' -fsS --max-time 0.2 "http://127.0.0.1:$port/info" >/dev/null 2>&1; then
            return 0
        fi
        kill -0 "$pid" 2>/dev/null || break
        sleep 0.05
    done
    if kill -0 "$pid" 2>/dev/null; then kill -TERM "$pid"; fi
    printf 'Node %s did not start.\n' "$port" >&2
    return 1
)

node_stop() (
    local port=$1 expected_peers=${2:-}
    if ! node_is_running "" "$port"; then
        printf 'Node %s is not running.\n' "$port" >&2
        return 1
    fi
    kill -TERM "$port"
    for ((i = 0; i < 40; i++)); do
        if ! node_is_running "" "$port"; then
            printf 'Stopped node %s.\n' "$port"
            return 0
        fi
        sleep 0.05
    done
    printf 'Node %s did not stop after SIGTERM.\n' "$port" >&2
    return 1
)

node_port_arg() {
    if [[ $# != 1 || ! $1 =~ ^[0-9]{1,5}$ ]] || (( 10#$1 < 1 || 10#$1 > 65535 )); then
        printf 'Usage: %s <node ID (port)>\n' "$0" >&2
        return 2
    fi
    port=$((10#$1))
    if [[ ! -d $kv_dir/bin ]]; then
        printf 'Start the cluster with run-instances.sh first.\n' >&2
        return 1
    fi
}

# Reject traffic before stopping the process so replication requests cannot
# queue in its TCP sockets and get applied when it wakes up.
node_firewall() {
    local action=$1 port=$2
    local -a firewall=(iptables)
    local -a rule=(-o lo -p tcp -d 127.0.0.1 --dport "$port"
        -m comment --comment "bedrock-pause-$EUID-$port" -j REJECT --reject-with tcp-reset)
    if ((EUID != 0)); then firewall=(sudo iptables); fi
    if [[ $action == add ]]; then
        "${firewall[@]}" -w -I OUTPUT 1 "${rule[@]}"
    else
        "${firewall[@]}" -w -D OUTPUT "${rule[@]}"
    fi
}

node_pause() (
    local port=$1
    if node_is_running "" "$port"; then
        kill -STOP "$port"
        printf 'Paused node %s.\n' "$port"
    else
        printf 'Node %s is not running.\n' "$port" >&2
    fi
)

node_resume() (
    local port=$1
    if node_is_running "" "$port"; then
        kill -CONT "$port"
        printf 'Resumed node %s.\n' "$port"
    else
        printf 'Node %s is not running.\n' "$port" >&2
    fi
)
