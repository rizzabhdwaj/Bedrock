#!/usr/bin/env bash
# Shared process management for the local cluster scripts (Linux).
script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)
kv_dir=$(cd -- "$script_dir/.." && pwd -P)
node_bin="$kv_dir/bin/bedrock"

node_peers() {
    local pid=$1 port=$2 executable i node_port='' peers=''
    local -a args=()
    [[ $pid =~ ^[1-9][0-9]*$ && -O /proc/$pid ]] || return 1
    executable=$(readlink "/proc/$pid/exe" 2>/dev/null) || return 1
    [[ ${executable% (deleted)} == "$node_bin" ]] || return 1
    mapfile -d '' -t args 2>/dev/null < "/proc/$pid/cmdline" || return 1
    for ((i = 1; i + 1 < ${#args[@]}; i++)); do
        case ${args[i]} in
            -port) node_port=${args[i+1]} ;;
            -peers) peers=${args[i+1]} ;;
        esac
    done
    [[ $node_port == "$port" && -n $peers ]] || return 1
    printf '%s\n' "$peers"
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

find_nodes() {
    local pid port peers executable i
    local -a args=()
    while read -r pid; do
        [[ $pid =~ ^[1-9][0-9]*$ && -O /proc/$pid ]] || continue
        executable=$(readlink "/proc/$pid/exe" 2>/dev/null) || continue
        [[ ${executable% (deleted)} == "$node_bin" ]] || continue
        args=()
        mapfile -d '' -t args 2>/dev/null < "/proc/$pid/cmdline" || continue
        port=''
        for ((i = 1; i + 1 < ${#args[@]}; i++)); do
            if [[ ${args[i]} == -port ]]; then
                port=${args[i+1]}
                break
            fi
        done
        [[ $port =~ ^[1-9][0-9]*$ ]] || continue
        peers=$(node_peers "$pid" "$port") || continue
        printf '%s %s %s\n' "$pid" "$port" "$peers"
    done < <(pgrep -u "$EUID" -x bedrock || true)
}

node_start() (
    local port=$1 peers=${2:-} pid=0 running_port running_peers i
    if read -r pid running_port running_peers < <(find_nodes); then
        if [[ $running_port == "$port" ]]; then
            printf 'Node %s is already running (PID %s).\n' "$port" "$pid" >&2
            return 1
        fi
        if [[ -z $peers ]]; then peers=$running_peers; fi
    fi
    if [[ -z $peers ]]; then
        printf 'No peer list available for node %s. Pass peers or start the cluster first.\n' "$port" >&2
        return 1
    fi
    cd -- "$kv_dir/bin" || return 1
    nohup "$node_bin" -port "$port" -peers "$peers" </dev/null >/dev/null 2>&1 &
    pid=$!
    for ((i = 0; i < 30; i++)); do
        if kill -0 "$pid" 2>/dev/null && node_peers "$pid" "$port" >/dev/null &&
            curl --noproxy '*' -fsS --max-time 0.2 "http://127.0.0.1:$port/info" >/dev/null 2>&1; then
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
    local port=$1 expected_peers=${2:-} pid peers i
    if ! read -r pid peers < <(find_node "$port"); then
        printf 'No Bedrock node found for port %s.\n' "$port" >&2
        return 1
    fi
    if [[ -n $expected_peers && $peers != "$expected_peers" ]]; then
        printf 'Node %s has a different peer list.\n' "$port" >&2
        return 1
    fi
    kill -TERM "$pid"
    for ((i = 0; i < 40; i++)); do
        if ! kill -0 "$pid" 2>/dev/null; then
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
    local port=$1 pid peers
    if ! read -r pid peers < <(find_node "$port"); then
        printf 'Node %s is not running.\n' "$port" >&2
        return 1
    fi
    kill -STOP "$pid"
    printf 'Paused node %s.\n' "$port"
)

node_resume() (
    local port=$1 pid peers
    if ! read -r pid peers < <(find_node "$port"); then
        printf 'Node %s is not running.\n' "$port" >&2
        return 1
    fi
    kill -CONT "$pid"
    printf 'Resumed node %s.\n' "$port"
)
