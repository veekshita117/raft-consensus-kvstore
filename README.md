# Distributed Raft Consensus Key-Value Store

A distributed, consensus-based key-value store implemented in Go using gRPC. It implements Raft leader election, replicated logs, an append-only CRC32-checksummed write-ahead log (WAL), snapshots with log compaction (`InstallSnapshot`), client deduplication and retry, ReadIndex linearizable reads, and Prometheus metrics.

---

## **Architecture Overview**

```text
                      +-------------------+
                      |    Client CLI     | (Client ID + SeqNum + Retry/Backoff)
                      +-------------------+
                                |
               (Forward request if sent to follower)
                                |
                                v
                      +-------------------+
                      |   Follower Proxy  | (Read/Write Forwarding)
                      +-------------------+
                                |
                                | (gRPC Forward)
                                v
                      +-------------------+
                      |      Leader       | (Raft State Machine + ReadIndex)
                      +-------------------+
                         /             \
       (Chunked WAL)    /               \  (Chunked WAL / InstallSnapshot)
                       v                 v
            +------------+             +------------+
            | Follower 1 |             | Follower 2 |
            +------------+             +------------+
                  |                          |
    (Apply Commit)|            (Apply Commit)|
                  v                          v
            +------------+             +------------+
            |  KV Store  |             |  KV Store  | (In-Memory State Machine)
            +------------+             +------------+
```

### **Component Details**

1. **Retrying Idempotent Client (`kvclient` & `client`)**: Tags writes (`Put`, `Delete`) with a client ID and monotonic sequence number, and retries across cluster endpoints (`--addrs`) with exponential backoff across leader changes. Only one write may be in flight per `kvclient.Client` at a time (enforced by holding a write mutex across sequence allocation and retries so out-of-order retries cannot be overtaken and deduplicated by newer writes).
2. **Follower Forwarding**: Followers forward client `PUT`, `DELETE`, and `GET` requests to the known leader over gRPC.
3. **Consensus Engine**: Drives transitions between Follower, Candidate, and Leader roles with randomized election timeouts (`150ms–300ms`), a `10ms` election ticker, `50ms` leader heartbeats, and `150ms` Raft RPC timeouts. Election timers reset when granting a vote, hearing from the current leader, starting an election, or when a leader steps down.
4. **Chunked Replication & Catch-Up**: `AppendEntries` batches are capped at 64 entries and 64 KiB payload size, and leaders continue sending consecutive batches until followers catch up (or switch to `InstallSnapshot` when a follower falls behind `lastIncludedIndex`).
5. **Safe Writes & Idempotency**: `Put` and `Delete` return success only after the log entry is applied in the term it was proposed, while respecting context deadlines and cancellation. `applyEntry` tracks `clientLastSeq` per `clientId` so retried writes apply at most once, including across restarts and snapshots.
6. **Linearizable Reads (`ReadIndex`)**: A newly elected leader appends a no-op entry in its term (ignored by `applyEntry`). `Get` waits for a commit in the current term, records `commitIndex`, confirms leadership with a majority heartbeat round, waits until `lastApplied >= readIndex`, and reads from `KVStore`. Partitioned leaders return an error instead of stale data.
7. **WAL & Snapshots**: `currentTerm` and `votedFor` are persisted atomically to `raft_state_<id>.json`, log entries are written to an append-only CRC32-checksummed WAL (`raft_wal_<id>.log`) with torn-tail recovery and conflict truncation, and snapshots (`raft_snap_<id>.json`) compact applied log prefixes once `--snapshot-threshold` entries accumulate.
8. **Observability**: Optional HTTP `/metrics` endpoint (`--metrics-addr`) exposing Prometheus metrics (`raft_term`, `raft_role`, `raft_commit_index`, `raft_elections_total`, `raft_request_duration_seconds`, and `raft_replication_lag_entries`).

---

## **System Specifications**

### **Protocol & Configuration**
- **Runtime**: Go (`go.mod` targets Go 1.26.0).
- **Communication Layer**: Protobuf and gRPC interfaces (`KVStore` and `RaftService` in [pb/kv.proto](pb/kv.proto)).
- **Cluster Configuration**: Static peer list supplied via `--peers`, storage directory via `--data-dir`, compaction threshold via `--snapshot-threshold` (default `500`), and optional Prometheus endpoint via `--metrics-addr`.

### **Persistence Guarantees**
- **Metadata (`raft_state_<id>.json`)**: Atomically written (`temp -> fsync -> rename -> dir fsync`) whenever `currentTerm` or `votedFor` changes.
- **Write-Ahead Log (`raft_wal_<id>.log`)**: Append-only length-prefixed binary records protected by IEEE CRC32 checksums and `fsync`ed before acknowledging RPCs or counting new leader entries. Conflict truncation truncates the WAL in place and `fsync`s; torn final records from mid-write crashes are truncated on startup, while mid-file corruption causes startup to exit with an error.
- **Snapshots (`raft_snap_<id>.json`)**: Stores `lastIncludedIndex`, `lastIncludedTerm`, serialized `KVStore` + `clientLastSeq`, and a CRC32 checksum atomically before compacting the WAL.

---

## **Directory Structure**

```text
├── .github/workflows/ci.yml # GitHub Actions CI (build, vet, race tests)
├── client/                  # CLI client binary
├── kvclient/                # Retrying client library (client ID, seq num, backoff)
├── pb/                      # Protobuf API definitions and generated gRPC code
├── server/                  # Raft server, WAL/snapshot storage, metrics, and tests
├── store/                   # Thread-safe in-memory key-value engine
├── Dockerfile               # Multi-stage container builder
└── docker-compose.yml       # 3-node container deployment with per-node volumes
```

---

## **Quickstart**

### **Prerequisites**
- Go 1.26+
- Docker Engine & Docker Compose V2 (for containerized runs)

### **Method 1: Local Native Launch**

1. **Build the server and client binaries**:
   ```bash
   go build -o kv-server ./server
   go build -o kv-client ./client
   ```

2. **Start the 3 local nodes in separate terminal windows**:
   - **Terminal 1**:
     ```bash
     ./kv-server --id 1 --port 8001 --peers "2:localhost:8002,3:localhost:8003" --data-dir ./data/node1 --metrics-addr :9101
     ```
   - **Terminal 2**:
     ```bash
     ./kv-server --id 2 --port 8002 --peers "1:localhost:8001,3:localhost:8003" --data-dir ./data/node2 --metrics-addr :9102
     ```
   - **Terminal 3**:
     ```bash
     ./kv-server --id 3 --port 8003 --peers "1:localhost:8001,2:localhost:8002" --data-dir ./data/node3 --metrics-addr :9103
     ```

3. **Run client operations against the cluster**:
   ```bash
   ./kv-client --addrs localhost:8001,localhost:8002,localhost:8003 put testKey testValue
   ./kv-client --addrs localhost:8001,localhost:8002,localhost:8003 get testKey
   ./kv-client --addrs localhost:8001,localhost:8002,localhost:8003 delete testKey
   ./kv-client --addrs localhost:8001,localhost:8002,localhost:8003 get testKey
   ```

### **Method 2: Docker Compose Orchestration**

1. **Start the containerized cluster** (each node persists state to its own named volume mounted at `/data`):
   ```bash
   docker compose up --build
   ```

2. **Execute client requests against the cluster**:
   ```bash
   ./kv-client --addr localhost:8001 put dockerKey dockerValue
   ./kv-client --addr localhost:8003 get dockerKey
   ```

### **Running Tests and Benchmarks**

```bash
go build ./...
go vet ./...
go test -race -count=20 ./...
go test -run='^$' -bench=BenchmarkClusterThroughputAndLatency -benchtime=2s ./server
```

---

## **Verification & Measured Benchmark**

### **Automated Test Coverage**
- 3-node in-process `bufconn` cluster tests with temporary data directories (`go test -race -count=20 ./...`) covering single leader per term, write replication, leader failover without data loss, full cluster restart, partitioned old leader rejection, crash recovery with torn WAL tail truncation, catching up a follower 1000 entries behind, snapshot compaction and `InstallSnapshot`, duplicate write deduplication across restarts and snapshots, client failover retries, Prometheus `/metrics`, and Porcupine linearizability checking under random partitions and restarts (`TestCluster_ChaosLinearizability`).

### **Benchmark Results**
- **Machine**: `Linux 7.0.0-42-generic x86_64`, `AMD Ryzen 5 7530U with Radeon Graphics` (6 cores / 12 threads), `go version go1.27.4 linux/amd64`
- **Cluster Setup**: 3-node in-process `bufconn` cluster, per-node `t.TempDir()` WAL + snapshot persistence (`fsync` per WAL append), single sequential `kvclient.Client`, `-benchtime=2s`
- **Command**: `go test -run='^$' -bench=BenchmarkClusterThroughputAndLatency -benchtime=2s ./server`

```text
BenchmarkClusterThroughputAndLatency/Put-12                 805           2975941 ns/op         336.0 ops/s          2.853 p50_ms          4.541 p99_ms
BenchmarkClusterThroughputAndLatency/Get-12                9592            216635 ns/op        4616 ops/s            0.2090 p50_ms         0.3570 p99_ms
BenchmarkClusterThroughputAndLatency/Mixed50_50-12         1512           1627069 ns/op         614.6 ops/s          2.503 p50_ms          4.109 p99_ms
```

---

## **Observed Run Logs**

Captured verbatim from a local 3-node run (`--id 1..3`, ports `8001..8003`, separate temporary `--data-dir` directories):

### **Client Output**
```text
$ ./kv-client --addr localhost:8003 put testKey testValue
Put Success: true, Message: Key successfully replicated and applied
$ ./kv-client --addr localhost:8002 get testKey
Get Found: true, Value: testValue
$ ./kv-client --addr localhost:8002 delete testKey
Delete Success: true, Message: Key successfully replicated and applied
$ ./kv-client --addr localhost:8001 get testKey
Get Found: false, Message: Key not found
```

### **Node 1 Logs (Follower Forwarding `Get`)**
```log
2026/12/17 02:00:34 [Node 1] Restored state from disk: currentTerm=0, votedFor=-1, lastIncludedIndex=0, logLen=1
2026/12/17 02:00:34 [Node 1] Connecting to Peer 2 at localhost:8002
2026/12/17 02:00:34 [Node 1] Connecting to Peer 3 at localhost:8003
2026/12/17 02:00:34 [Node 1] gRPC Server listening on :8001...
2026/12/17 02:00:34 [Node 1] Received RequestVote from Candidate 3 for Term 1. Local Term: 0, votedFor: -1
2026/12/17 02:00:34 [Node 1] Stepping down to Follower. Term: 0 -> 1
2026/12/17 02:00:34 [Node 1] Granted vote to Candidate 3 for Term 1
2026/12/17 02:00:34 [Node 1] Follower updated commitIndex from 0 to 1
2026/12/17 02:00:35 [Node 1] Follower updated commitIndex from 1 to 2
2026/12/17 02:00:35 [Node 1] Applied PUT key: "testKey", value: "testValue" at log index 2
2026/12/17 02:00:35 [Node 1] Forwarding Get request to Leader 3
```

### **Node 2 Logs (Follower Forwarding `Get` and `Delete`)**
```log
2026/12/17 02:00:34 [Node 2] Restored state from disk: currentTerm=0, votedFor=-1, lastIncludedIndex=0, logLen=1
2026/12/17 02:00:34 [Node 2] Connecting to Peer 3 at localhost:8003
2026/12/17 02:00:34 [Node 2] Connecting to Peer 1 at localhost:8001
2026/12/17 02:00:34 [Node 2] gRPC Server listening on :8002...
2026/12/17 02:00:34 [Node 2] Received RequestVote from Candidate 3 for Term 1. Local Term: 0, votedFor: -1
2026/12/17 02:00:34 [Node 2] Stepping down to Follower. Term: 0 -> 1
2026/12/17 02:00:34 [Node 2] Granted vote to Candidate 3 for Term 1
2026/12/17 02:00:34 [Node 2] Follower updated commitIndex from 0 to 1
2026/12/17 02:00:35 [Node 2] Follower updated commitIndex from 1 to 2
2026/12/17 02:00:35 [Node 2] Applied PUT key: "testKey", value: "testValue" at log index 2
2026/12/17 02:00:35 [Node 2] Forwarding Get request to Leader 3
2026/12/17 02:00:35 [Node 2] Forwarding Delete request to Leader 3
```

### **Node 3 Logs (Elected Leader in Term 1)**
```log
2026/12/17 02:00:34 [Node 3] Restored state from disk: currentTerm=0, votedFor=-1, lastIncludedIndex=0, logLen=1
2026/12/17 02:00:34 [Node 3] Connecting to Peer 1 at localhost:8001
2026/12/17 02:00:34 [Node 3] Connecting to Peer 2 at localhost:8002
2026/12/17 02:00:34 [Node 3] gRPC Server listening on :8003...
2026/12/17 02:00:34 [Node 3] Started election for Term 1
2026/12/17 02:00:34 [Node 3] Received vote from Peer 1, total votes: 2
2026/12/17 02:00:34 [Node 3] Became Leader for Term 1!
2026/12/17 02:00:34 [Node 3] Leader updated commitIndex from 0 to 1
2026/12/17 02:00:35 [Node 3] Leader appended PUT at log index 2. Key: "testKey"
2026/12/17 02:00:35 [Node 3] Leader updated commitIndex from 1 to 2
2026/12/17 02:00:35 [Node 3] Applied PUT key: "testKey", value: "testValue" at log index 2
2026/12/17 02:00:35 [Node 3] Get key: "testKey"
2026/12/17 02:00:35 [Node 3] Leader appended DELETE at log index 3. Key: "testKey"
2026/12/17 02:00:35 [Node 3] Leader updated commitIndex from 2 to 3
2026/12/17 02:00:35 [Node 3] Applied DELETE key: "testKey" at log index 3
2026/12/17 02:00:35 [Node 3] Get key: "testKey"
```

---

## **Known Limitations & Future Scope**

1. **Single-RPC `InstallSnapshot` Transfer**:
   `InstallSnapshot` sends the full snapshot byte payload in one unary gRPC message rather than streaming/chunking by offset, so very large state snapshots are bounded by gRPC's max message size.
2. **Unbounded Client Deduplication Table**:
   `clientLastSeq` retains the highest `seqNum` for every `clientId` seen (persisted in snapshots) without TTL eviction.
3. **In-Memory State Machine Rebuilt After Snapshot**:
   `KVStore` resides in memory; on restart, it loads the latest snapshot and replays any committed WAL suffix once a leader commits in its current term.
4. **Static Cluster Membership (Raft §6)**:
   Peer addresses are fixed at startup via `--peers`; dynamic membership changes (joint consensus) are not implemented.
5. **Plaintext gRPC Transport**:
   Inter-node and client gRPC connections use `insecure.NewCredentials()` without TLS or authentication.
