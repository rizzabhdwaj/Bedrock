# Bedrock

A distributed, persistent key-value store built from scratch in Go, inspired by etcd.

Bedrock is an experimental database engine designed to explore distributed consensus, storage engine internals, concurrency, fault tolerance, and data consistency without relying on external databases or existing consensus implementations.

## Objectives

- Build a persistent storage engine from scratch.
- Implement the Raft consensus algorithm.
- Provide strongly consistent reads and writes.
- Support automatic leader election and failover.
- Ensure data durability and crash recovery.
- Explore performance optimization and concurrent request processing.

## Architecture

```text
                 Client / CLI
                      |
                Network Layer
                      |
               Raft Consensus
                      |
                State Machine
                      |
                Storage Engine
                      |
              Persistent Storage
```

Each node will maintain its own local storage and participate in distributed consensus to maintain a consistent replicated state across the cluster.

## Run five local instances

```bash
./run-instances.sh        # ports 8080–8084
./run-instances.sh 9000   # ports 9000–9004 instead
```

The launcher builds the server once and starts five nodes on `127.0.0.1`.
Each node uses its port as its ID and receives the same fixed peer list. Nodes
exchange votes and heartbeats over HTTP, and three votes elect a leader. Send
a write to any node: followers forward it to the leader, which applies it and
replicates it to the other nodes. Press Ctrl+C to stop the cluster.

## k6 chaos run

With all five nodes already running, run `./chaos-test.sh`. It seeds 1,500 unique
keys, then runs random PUT/DELETE traffic for 60 seconds and terminates the
current leader after 20 seconds. It prints successful and failed writes and
deletes for both phases. Set `TARGET_KEYS`, `VUS`, `K6_DURATION`,
`CHAOS_AFTER_SECONDS`, or `START_PORT` to change the run. The killed node stays
down; restart it with `./start-node.sh <port>` after the test.

On Linux, stop and restart an individual node from this directory using its port
as its ID:

```bash
./kill-node.sh 8082
./start-node.sh 8082
```

The stop script can also find nodes started by older versions of the launcher
and save their peer lists. Restarts reuse the original membership, including for
custom port ranges. Restarted nodes run in the background, with output in
`bin/node-<port>.log`. Restarted nodes replay `bin/node-<port>.wal` before serving requests;
a restarted follower catches up from the current leader. These scripts require Bash, `flock`, `pgrep`, and `curl`.

To make a follower miss a write without losing its existing in-memory state:

```bash
./pause-node.sh 8082
curl -fsS -X PUT --data-binary 'while paused' http://127.0.0.1:8080/kv/gap-test
./resume-node.sh 8082
curl -fsS http://127.0.0.1:8082/log
```

Choose a follower to pause and send the PUT to a different, active node. The
pause script stops the process and temporarily rejects loopback TCP traffic to
its port so new replication requests cannot queue. This requires Linux and
`iptables` access via `sudo`. Resume the node before stopping the cluster to
remove the traffic block. On resume, the follower catches up from the leader in the background.

```bash
curl -fsS http://127.0.0.1:8080/info # role, term, and leader ID
curl -fsS -X PUT --data-binary 'hello' http://127.0.0.1:8081/kv/greeting
curl -fsS http://127.0.0.1:8084/kv
curl -fsS http://127.0.0.1:8084/log
```

Writes wait for a majority to persist the entry before the leader applies it and replies. Leaders retry missing entries and replace conflicting uncommitted suffixes. Reads are local and may lag behind the leader.

## Write-ahead log

The Raft log is the ordered list of entries the nodes replicate. Bedrock keeps it in memory while running and saves it on disk as a write-ahead log (WAL). Each node syncs its WAL before acknowledging replication. The file is one command per line:

```text
PUT name Rishu
PUT balance 500
PUT balance 800
DELETE name
```

Keys with spaces and values with newlines or binary bytes are escaped so every command stays on one line.
Raft terms, votes, and the commit index live in the companion `.wal.meta` file. Keep both files together when restarting a node.
When starting the server directly, the default file is `node-<port>.wal` in the working directory; use `-wal <path>` to override it.
Prometheus metrics are exposed at `http://127.0.0.1:<port>/metrics`; the repository-root `prometheus.yml` scrapes the default five-node cluster every second.

To follow a write, start at `propose` in `internals/raft/log.go`: it saves the entry and waits. `advanceCommit` in `replication.go` checks which index a majority has stored. When that index is from the current term, `commitTo` applies all newly committed entries. The leader sends its commit index in append requests and heartbeats.

On restart, only the saved committed prefix is applied. Older WALs have no commit index, so their entries remain in the log and are applied only once a new write commits their prefix. A new leader can likewise confirm an older prefix by committing a write in its current term.

## Development Roadmap

### Phase 1 — In-Memory Storage Engine

- [ ] Basic GET, PUT and DELETE operations
- [ ] Concurrent reads and writes
- [ ] Thread-safe data structures
- [ ] Unit tests
- [ ] Performance benchmarks

### Phase 2 — Persistent Storage Engine

- [ ] Binary record format
- [ ] Disk-based storage
- [x] Write-ahead logging
- [ ] Key indexing
- [ ] Crash recovery
- [ ] Checksums and corruption detection
- [ ] Compaction

### Phase 3 — Networking

- [ ] Client-server communication
- [ ] Request and response protocol
- [ ] Concurrent connection handling
- [ ] Command-line client
- [x] Inter-node communication

### Phase 4 — Distributed Consensus

- [ ] Raft implementation
- [x] Leader election
- [x] Log replication with follower catch-up
- [x] Quorum-based commitment
- [x] Follower log conflict repair
- [x] Automatic leader re-election
- [ ] Snapshot installation

### Phase 5 — Advanced Features

- [ ] Linearizable reads
- [ ] Multi-version concurrency control (MVCC)
- [ ] Atomic transactions
- [ ] Compare-and-swap operations
- [ ] Key expiration and leases
- [ ] Watch streams

### Phase 6 — Reliability and Performance

- [ ] Network partition testing
- [ ] Fault injection
- [ ] Linearizability verification
- [ ] CPU and memory profiling
- [ ] Throughput and latency benchmarks
- [ ] Prometheus metrics

## Project Structure

```text
bedrock/
├── cmd/
│   ├── bedrock/
│   └── bedrockctl/
├── internals/
│   ├── raft/
│   ├── server/
│   └── storage/
├── go.mod
├── run-instances.sh
└── readme.md
```

Add client-facing routes in `internals/server/` and work on the key-value store in `internals/storage/`. Consensus and its WAL live in `internals/raft/`.

## Getting Started

### Prerequisites

- Go
- Git
- Make

### Build and Run

```bash
git clone https://github.com/rishabh1244/bedrock.git
cd bedrock

make build       # Build bin/bedrock and bin/bedrockctl
make run-server  # Build and run the server
```

Use `make build-server` or `make build-cli` to build just one binary. In a second terminal, run the CLI against the running server:

```bash
make run-cli ARGS='put greeting "hello world"'
make run-cli ARGS=get
make run-cli ARGS='delete greeting'
```

The HTTP server listens on `127.0.0.1:8080` and replays `node-8080.wal` on startup.

```bash
# Insert or replace a key with the raw request body (up to 1 MiB).
curl -X PUT --data-binary 'hello' http://127.0.0.1:8080/kv/greeting

# Fetch the whole store as JSON. Byte values are base64-encoded.
curl http://127.0.0.1:8080/kv
# {"greeting":"aGVsbG8="}

# Delete a key.
curl -X DELETE http://127.0.0.1:8080/kv/greeting
```

### Build check

```bash
go build ./...
```

## Design Principles

- Correctness before performance.
- Durability must be an explicit guarantee.
- Storage and consensus must remain independent subsystems.
- Failures are expected, not exceptional.
- Core database components are implemented from scratch.
- Architectural decisions should be driven by measurable trade-offs.

## References

- [Raft Consensus Algorithm](https://raft.github.io/)
- [etcd](https://github.com/etcd-io/etcd)
- [bbolt](https://github.com/etcd-io/bbolt)
- [Pebble](https://github.com/cockroachdb/pebble)
- [Designing Data-Intensive Applications](https://dataintensive.net/)

## Project Status

**Early development — Phase 1: In-Memory Storage Engine.**

Bedrock is an educational and experimental systems engineering project. It is not currently intended for production use.
