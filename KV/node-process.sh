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
    local state="$kv_dir/bin/node-$port.state"
    flock -x 9
    if [[ -f $state ]]; then read -r pid peers < "$state"; fi
    if node_is_running "$pid" "$port" "$peers" ||
        read -r pid _ < <(find_node "$port"); then
        printf 'Node %s is already running (PID %s).\n' "$port" "$pid" >&2
        return 1
    fi
    peers=${requested_peers:-$peers}
    if [[ -z $peers ]]; then
        printf 'No saved cluster membership for node %s. Start the cluster with run-instances.sh first.\n' "$port" >&2
        return 1
    fi

    cd -- "$kv_dir/bin" || return 1
    nohup "$node_bin" -port "$port" -peers "$peers" \
        </dev/null >> "$kv_dir/bin/node-$port.log" 2>&1 9>&- &
    pid=$!
    printf '%s %s\n' "$pid" "$peers" > "$state"
    for ((i = 0; i < 30; i++)); do
        if node_is_running "$pid" "$port" "$peers" &&
            curl --noproxy '*' -fsS --max-time 0.2 "http://127.0.0.1:$port/info" >/dev/null 2>&1; then
            printf 'Started node %s (PID %s). Log: %s/bin/node-%s.log\n' "$port" "$pid" "$kv_dir" "$port"
            return 0
        fi
        kill -0 "$pid" 2>/dev/null || break
        sleep 0.05
    done
    if node_is_running "$pid" "$port" "$peers"; then kill -TERM "$pid"; fi
    printf 'Node %s did not start. Check %s/bin/node-%s.log\n' "$port" "$kv_dir" "$port" >&2
    return 1
) 9> "$kv_dir/bin/node-$1.lock"

node_stop() (
    local port=$1 expected_peers=${2:-} pid=0 peers='' i
    local state="$kv_dir/bin/node-$port.state"
    flock -x 9
    if [[ -f $state ]]; then read -r pid peers < "$state"; fi
    if [[ -n $expected_peers && $peers != "$expected_peers" ]]; then return 1; fi
    if ! node_is_running "$pid" "$port" "$peers"; then
        if [[ -n $expected_peers ]] || ! read -r pid peers < <(find_node "$port"); then
            printf 'No running Bedrock node found for port %s in this checkout.\n' "$port" >&2
            return 1
        fi
        printf '%s %s\n' "$pid" "$peers" > "$state"
    fi
    kill -TERM "$pid"
    for ((i = 0; i < 40; i++)); do
        if ! node_is_running "$pid" "$port" "$peers"; then
            printf 'Stopped node %s.\n' "$port"
            return 0
        fi
        sleep 0.05
    done
    printf 'Node %s did not stop after SIGTERM.\n' "$port" >&2
    return 1
) 9> "$kv_dir/bin/node-$1.lock"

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
    local state="$kv_dir/bin/node-$port.paused"
    flock -x 9
    if [[ -e $state ]]; then
        printf 'Node %s is already paused; use resume-node.sh first.\n' "$port" >&2
        return 1
    fi
    if ! read -r pid peers < <(find_node "$port"); then
        printf 'No running Bedrock node found for port %s in this checkout.\n' "$port" >&2
        return 1
    fi
    printf '%s %s\n' "$pid" "$peers" > "$state"
    if ! node_firewall add "$port"; then
        rm -- "$state"
        return 1
    fi
    if ! node_is_running "$pid" "$port" "$peers" || ! kill -STOP "$pid"; then
        printf 'Could not pause node %s. Run resume-node.sh %s to clear its traffic block.\n' "$port" "$port" >&2
        return 1
    fi
    printf 'Paused node %s (PID %s). Its in-memory state is retained.\n' "$port" "$pid"
) 9> "$kv_dir/bin/node-$1.lock"

node_resume() (
    local port=$1 pid peers
    local state="$kv_dir/bin/node-$port.paused"
    flock -x 9
    if [[ ! -f $state ]]; then
        printf 'Node %s has no recorded pause.\n' "$port" >&2
        return 1
    fi
    read -r pid peers < "$state"
    node_firewall remove "$port"
    if node_is_running "$pid" "$port" "$peers"; then
        kill -CONT "$pid"
        printf 'Resumed node %s (PID %s).\n' "$port" "$pid"
    else
        printf 'Removed the traffic block for node %s; its original process is gone.\n' "$port"
    fi
    rm -- "$state"
) 9> "$kv_dir/bin/node-$1.lock"
