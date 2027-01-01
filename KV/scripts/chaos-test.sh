#!/usr/bin/env bash
set -euo pipefail

script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)
source "$script_dir/node-process.sh"

start_port=${START_PORT:-8080}
target_keys=${TARGET_KEYS:-1500}
vus=${VUS:-20}
duration=${CHAOS_DURATION:-60s}
chaos_after=${CHAOS_AFTER_SECONDS:-20}

for command in k6 curl python3; do
    if ! command -v "$command" >/dev/null 2>&1; then
        printf 'Missing required command: %s\n' "$command" >&2
        exit 1
    fi
done

if [[ ! $start_port =~ ^[0-9]{1,5}$ ]] || ((start_port < 1 || start_port > 65531)) ||
   [[ ! $target_keys =~ ^[1-9][0-9]*$ ]] || [[ ! $vus =~ ^[1-9][0-9]*$ ]] ||
   [[ ! $chaos_after =~ ^[1-9][0-9]*$ ]]; then
    printf 'Invalid START_PORT, TARGET_KEYS, VUS, or CHAOS_AFTER_SECONDS.\n' >&2
    exit 2
fi

run_id="bedrock-$(date +%s)-$$"
summary_dir=$(mktemp -d)
k6_pid=''
cleanup() {
    if [[ -n $k6_pid ]] && kill -0 "$k6_pid" 2>/dev/null; then
        kill -TERM "$k6_pid" 2>/dev/null || true
        wait "$k6_pid" 2>/dev/null || true
    fi
    rm -rf -- "$summary_dir"
}
trap cleanup EXIT

common=(--env "START_PORT=$start_port" --env "TARGET_KEYS=$target_keys" --env "VUS=$vus" --env "RUN_ID=$run_id")

printf 'Seeding %s unique keys across ports %s-%s…\n' "$target_keys" "$start_port" "$((start_port + 4))"
k6 run "${common[@]}" --env MODE=populate --env "SUMMARY_FILE=$summary_dir/populate.json" "$script_dir/../chaos.js"

printf 'Running random PUT/DELETE traffic for %s; leader will be killed after %ss.\n' "$duration" "$chaos_after"
k6 run "${common[@]}" --env MODE=churn --env "CHAOS_DURATION=$duration" --env "SUMMARY_FILE=$summary_dir/churn.json" "$script_dir/../chaos.js" &
k6_pid=$!
sleep "$chaos_after"

leader_port=$(python3 - "$start_port" <<'PY'
import json
import sys
import urllib.request

start = int(sys.argv[1])
for port in range(start, start + 5):
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{port}/info", timeout=0.5) as response:
            node = json.load(response)
        if node.get("role") == "Leader":
            print(port)
            break
    except Exception:
        pass
PY
)

if [[ -n $leader_port ]]; then
    read -r leader_pid _ < <(find_node "$leader_port") || {
        printf 'Found leader :%s, but could not find its Bedrock process.\n' "$leader_port" >&2
        wait "$k6_pid" || true
        exit 1
    }
    printf 'Killing leader :%s (PID %s) during load.\n' "$leader_port" "$leader_pid"
    kill -TERM "$leader_pid"
    revive_delay=$((RANDOM % 10 + 1))
    printf 'Reviving node :%s after a random %ss outage.\n' "$leader_port" "$revive_delay"
    sleep "$revive_delay"
    if node_start "$leader_port"; then
        printf 'Node :%s is back in the cluster.\n' "$leader_port"
    else
        printf 'Could not revive node :%s.\n' "$leader_port" >&2
        revive_failed=1
    fi
else
    printf 'No leader found to kill; continuing load result collection.\n' >&2
fi

wait "$k6_pid"
k6_pid=''

python3 - "$summary_dir/populate.json" "$summary_dir/churn.json" <<'PY'
import json
import sys

total = {name: 0 for name in (
    "successful_puts", "failed_puts", "successful_deletes", "failed_deletes"
)}
for path in sys.argv[1:]:
    with open(path, encoding="utf-8") as summary_file:
        for name, count in json.load(summary_file).items():
            total[name] += count

print("\nTotal chaos run:")
print(f"  successful PUT/appends: {total['successful_puts']}")
print(f"  failed PUTs: {total['failed_puts']}")
print(f"  successful DELETEs: {total['successful_deletes']}")
print(f"  failed DELETEs: {total['failed_deletes']}")
PY

if [[ ${revive_failed:-0} == 1 ]]; then exit 1; fi
