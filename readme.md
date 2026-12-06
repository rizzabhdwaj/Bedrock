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

The launcher builds the server once and runs five independent in-memory stores
on `127.0.0.1`. Press Ctrl+C to stop all five. To check an instance, run
`curl -fsS http://127.0.0.1:8080/kv` from another terminal.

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
- [ ] Write-ahead logging
- [ ] Key indexing
- [ ] Crash recovery
- [ ] Checksums and corruption detection
- [ ] Compaction

### Phase 3 — Networking

- [ ] Client-server communication
- [ ] Request and response protocol
- [ ] Concurrent connection handling
- [ ] Command-line client
- [ ] Inter-node communication

### Phase 4 — Distributed Consensus

- [ ] Raft implementation
- [ ] Leader election
- [ ] Log replication
- [ ] Quorum-based commitment
- [ ] Log conflict resolution
- [ ] Automatic failover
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
├── main.go
├── internal/
│   └── storage/
│       ├── memory.go
│       └── memory_test.go
├── go.mod
└── README.md
```

The project structure will evolve as additional subsystems are implemented.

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
```

The HTTP server listens on `127.0.0.1:8080` and starts with an empty store. Data is lost on restart.

```bash
# Insert or replace a key with the raw request body (up to 1 MiB).
curl -X PUT --data-binary 'hello' http://127.0.0.1:8080/kv/greeting

# Fetch the whole store as JSON. Byte values are base64-encoded.
curl http://127.0.0.1:8080/kv
# {"greeting":"aGVsbG8="}
```

### Testing

```bash
go test ./...
go test -race ./...
```

### Benchmarks

```bash
go test -bench=. -benchmem ./...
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
