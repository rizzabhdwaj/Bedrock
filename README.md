# Bedrock

Bedrock is an experimental distributed key-value store written in Go, with a React dashboard for watching a local cluster. It’s a hands-on way to explore Raft-style leader elections, write forwarding, and what happens when replicas miss updates.

**Current status:** Each node persists its log to a text WAL. Writes wait for a majority to save the entry, and each node applies only committed entries. Reads are node-local and may lag behind the leader.

## Quick start

For the five-node demo, use Linux with Go 1.27.4 or later, Make, Bash, `pgrep`, and `curl`. The optional dashboard also needs Node.js 24 LTS and npm.

From the repository root, start the cluster:

```bash
bash KV/scripts/run-instances.sh
```

This builds the Go server and starts five nodes on `127.0.0.1:8080`–`8084`. Each node uses its port as its ID. Leave the launcher running; press `Ctrl+C` to stop the cluster.

After a leader is elected, try these commands in another terminal:

```bash
curl -fsS http://127.0.0.1:8080/info
curl -fsS -X PUT --data-binary 'hello' http://127.0.0.1:8081/kv/greeting
curl -fsS http://127.0.0.1:8084/kv
curl -fsS http://127.0.0.1:8084/log
```

If node `8084` received the write, its `/kv` response includes `{"greeting":"aGVsbG8="}`. Byte values are base64-encoded in JSON.

### Open the dashboard

With the cluster still running, start the dashboard from the repository root in a separate terminal:

```bash
cd dashboard
npm ci
npm run dev
```

Open <http://127.0.0.1:5173>. The dashboard shows roles, terms, reported leaders, HTTP reachability, and differences between local logs. Select a node to inspect its key-value snapshot or submit a write.

To use a different port range, start the cluster with `bash KV/scripts/run-instances.sh 9000` and start the dashboard with `BEDROCK_START_PORT=9000 npm run dev`.

### Use the CLI

From the repository root, with a node listening on port `8080`:

```bash
make -C KV build-cli
./KV/bin/bedrockctl put greeting 'hello world'
./KV/bin/bedrockctl get
```

For a standalone node instead of a cluster, run `make -C KV run-server` after stopping any cluster using port `8080`.

## Architecture

```mermaid
flowchart LR
    CLI["bedrockctl / curl"] -->|HTTP| API
    UI["React dashboard"] <-->|"WebSocket: /cluster-socket"| Bridge["Vite bridge"]
    Bridge -->|"HTTP to each node"| API

    subgraph Node["Go node · one process per port"]
        API["HTTP handlers"] --> Raft["Raft-style node logic"]
        Raft --> Log["Command log backed by a text WAL"]
        Raft --> Store["In-memory key-value store"]
    end

    Raft <-->|"HTTP RPCs: votes, heartbeats, writes"| Peers["Other Go nodes"]
```

Each node owns its own log and key-value map. Membership is fixed at startup, and nodes exchange JSON RPCs over localhost HTTP. The dashboard’s Vite bridge polls `/info` and `/log/page` about once per second while clients are connected and fetches `/kv` on demand. The dashboard compares separately sampled node responses, so it doesn’t show an atomic cluster-wide snapshot.

### Leader election and writes

If a follower stops receiving heartbeats, it can start a new term and request votes. Three votes are needed in the default five-node cluster. Once elected, the leader sends heartbeats to keep followers from starting new elections.

```mermaid
sequenceDiagram
    participant C as Client
    participant F as Receiving follower
    participant L as Leader
    participant P as Other followers

    C->>F: PUT /kv/greeting
    F->>L: POST /raft/propose
    L->>L: Sync WAL
    par Replicate to peers
        L->>F: POST /raft/apply (previous index and term, next entry)
        F-->>L: Acknowledge matching prefix
    and
        L->>P: POST /raft/apply (previous index and term, next entry)
        P-->>L: Acknowledge matching prefix
    end
    L->>L: After majority, persist commit index and apply
    L-->>F: Success after commit
    F-->>C: 204 No Content on success
```

A write sent directly to the leader skips the forwarding step. Success means a majority persisted the entry and the leader applied it. Followers apply it when the leader tells them it committed. A timed-out entry may still commit later. On restart, a node replays through its saved commit index.

## HTTP API

| Endpoint | Behavior |
| --- | --- |
| `PUT /kv/{key}` | Insert or replace a key with raw request bytes, up to 1 MiB. Returns `204` on success. |
| `DELETE /kv/{key}` | Remove a key. Returns `204` on success. |
| `GET /kv` | Return the responding node’s entire key-value snapshot. |
| `GET /info` | Return the node ID, role, term, and known leader ID when available. |
| `GET /log` | Return the responding node’s local command log. |
| `GET /log/page` | Return metadata for up to 12 local entries, newest page by default. Use `?before=<index>` for the previous page. |
| `GET /node` | Return a single snapshot of the responding node’s peers, election state, background RPC activity, replication progress, log, and key-value store. |

Query each port to inspect every node in the default cluster:

```bash
for port in {8080..8084}; do
  curl -fsS "http://127.0.0.1:$port/node"
done
```

Each response reflects one node at the time it was sampled. As with `/kv` and `/log`, byte values are base64-encoded. `commit_index` is the last entry applied to that node’s store. On the leader, `progress` tracks each follower: `match_index` is the end of the last confirmed matching prefix (`0` means none confirmed), and `next_index` is the next log position the leader will try.

Each node exposes its own Prometheus metrics at `GET /metrics`. The root [`prometheus.yml`](prometheus.yml) scrapes ports `8080`–`8084` every second.

## Repository layout

| Path | Responsibility |
| --- | --- |
| [`KV/cmd/bedrock/`](KV/cmd/bedrock/) | Server startup and route wiring |
| [`KV/scripts/`](KV/scripts/) | Local node and cluster management scripts |
| [`KV/cmd/bedrockctl/`](KV/cmd/bedrockctl/) | Command-line client |
| [`KV/internals/raft/`](KV/internals/raft/) | Consensus, peer RPCs, and WAL recovery |
| [`KV/internals/server/`](KV/internals/server/) | Client and dashboard HTTP endpoints |
| [`KV/internals/storage/`](KV/internals/storage/) | In-memory key-value store |
| [`dashboard/`](dashboard/) | React UI and Vite WebSocket bridge |

## Development

```bash
# From the repository root
(cd KV && go build ./...)
(cd dashboard && npm run typecheck)  # after npm ci
```

See [KV script commands](KV/scripts/README.md) for starting, stopping, and testing nodes.
