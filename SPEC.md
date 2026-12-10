# raft-kv: SPEC

A sharded, linearizable key-value store on my own Raft implementation in Go, tested by a deterministic fault-injecting simulator and checked with Porcupine.

This file is the contract the build agents follow. If the code and this file disagree, fix one of them in the same commit and note it in PROGRESS.md "Decisions".

Contents: 1 Goal and interview story, 2 Decisions, 3 Architecture, 4 Data, targets and tools, 5 Method, 6 Repo layout, 7 Milestones, 8 Measurement plan for the CV bullet, 9 Experiments, results table, key plot, 10 Resource plan, 11 Risks, 12 Build steps.

---

## 1. Goal and interview story

**Target CV bullet (placeholders stay unfilled until measured):**

> Built a sharded, linearizable key-value store on my own Raft implementation in Go (leader election, log compaction, snapshots); passed Porcupine linearizability checks across [N] randomized runs with partitions and crashes; [X] ops/s at p99 [Y] ms on a 5-node cluster.

**Goal.** Build Raft from the paper (Figure 2 plus snapshots), put a replicated KV service and a sharded layer on it, and prove it holds up when the network and the machines misbehave. The proof is the point: a deterministic simulator that replays any failing seed bit-for-bit, invariant checkers that watch the Raft safety properties on every event, Porcupine on every client history, and *mutants* (deliberately broken variants) that show the tests would notice real bugs.

**Interview story (what I must be able to explain line by line):**
1. Raft core as a pure, single-threaded state machine (`Tick`, `Step`, `Propose`, `Ready`): no goroutines, no clock, no I/O except a `Storage` interface. Why: the same code runs under a virtual clock in the simulator and under real goroutines/gRPC in production.
2. Every Figure 2 rule is a numbered comment at the handler that implements it.
3. Persist-before-respond: the leader and followers only release messages after `Storage.Sync()`; group commit makes one fsync cover a whole batch.
4. The simulator: one seed fully determines the run (network faults, crashes, clock skew, workload). A failing seed is a permanent regression test.
5. Linearizability: what Porcupine checks, how histories are recorded (call/return timestamps, pending operations), why per-key partitioning is sound.
6. Exactly-once: client (id, seq) dedup table inside the replicated state machine, shipped with shards on migration.
7. Sharding: config service on its own Raft group, pull-based shard migration with a per-shard state machine.
8. One real failure the harness found and I debugged (README "failure story"; must be a real seed, or clearly labelled as a mutant if the harness found none in the real code).

---

## 2. Decisions (choices the brief leaves open; each also goes into PROGRESS.md)

| # | Decision | Reason |
|---|----------|--------|
| D1 | Language Go 1.27 (`~/miniconda3/envs/swecy/bin/go`), module `github.com/dangnguyenducanh/raft-kv`, `go 1.27.5` in `go.mod`. | Host toolchain; system go 1.18 is too old. |
| D2 | **Raft core is a deterministic state machine driven from outside** (etcd/raft style API, much smaller). No goroutines, `time`, `sync`, global `math/rand` in `internal/raft`, `internal/rsm`, `internal/kv`, `internal/shardctrler`, `internal/shardkv`, `internal/client`. A script (`scripts/lint_determinism.sh`) greps for these imports and fails the build check. | A seed must replay exactly; Go's scheduler is not deterministic, so determinism has to come from not using it. Virtual time also makes 500+ runs per test cheap on 3 cores. |
| D3 | Two runtimes for the same server code: `internal/sim` (virtual clock, one goroutine, seeded PRNG) and `internal/host` (one goroutine per replica, real ticker, gRPC). Servers expose `Tick()`, `Recv(from, msg)`, `HandleClient(req, reply func(resp))`, `Flush()`. | Tests exercise the production code, not a mock of it. |
| D4 | Transport interface `transport.Transport{ Send(to Addr, env *pb.Envelope) }` plus a receive callback; asynchronous, best-effort, may drop/duplicate/reorder. Implementations: `simnet` (tests), `grpcnet` (production: one client-streaming RPC per peer pair, per-peer bounded queue, drop on overflow, reconnect with backoff), `maelstromnet` (optional M7). | Raft tolerates loss; a fire-and-forget message model is also the easiest to fault-inject. |
| D5 | Wire format: protobuf (`google.golang.org/protobuf` v1.36.12) generated with `protoc` 37.0 + `protoc-gen-go` v1.36.12 + `protoc-gen-go-grpc` v1.6.2; generated code is **committed** under `internal/pb/` so a plain `go build` works. `scripts/gen_proto.sh` downloads protoc into `tools/protoc/` (gitignored). The simulator marshals/unmarshals every message (no aliasing, codec round-trip tested for free). | Versions are pinned in `tools/versions.env` and were reachable on 2026-12-10. |
| D6 | gRPC: `google.golang.org/grpc` v1.85.1. Porcupine: `github.com/anishathalye/porcupine` v1.3.1. No other third-party runtime dependency. Plotting only: matplotlib 3.11 + pandas 3.1 already in `swecy` (`scripts/requirements.txt`). | Minimal dependencies; each one is explainable. |
| D7 | Persistence: own write-ahead log (`internal/storage/wal`), CRC-32C framed records, plus an atomically replaced snapshot file. Fsync policy flag `--fsync=sync` (default; fsync before releasing any message that depends on the data, group commit per `Ready` batch) or `--fsync=none` (benchmarks only, to separate protocol cost from disk cost; labelled unsafe). | Owner needs persistence of currentTerm/votedFor/log; fsync policy must appear next to every benchmark number. |
| D8 | Reads go **through the Raft log** (baseline, trivially linearizable). Optional experiment E8: ReadIndex (dissertation 6.4), also Porcupine-checked. Leader leases are **not** built (they depend on bounded clock drift; the simulator injects drift). | Simplest correct thing first; the read-heavy benchmark then has an honest "before" number. |
| D9 | No PreVote, no CheckQuorum, no membership change. Fixed membership per group. Known consequence (a rejoining partitioned node with a large term can disturb a healthy leader) is measured in optional E9 and listed under limits. | Scope; owner brief does not ask for them. |
| D10 | KV operations: `Get`, `Put`, `Append`, `CAS(expect, new, create)`. State per key is `(value, exists)`. `Get` returns `(value, found)`. CAS on a missing key fails with `NO_KEY` unless `create`. | Get/Put/Append are required; CAS plus existence semantics are what the optional Maelstrom `lin-kv` workload needs, and they make the Porcupine model more discriminating. |
| D11 | Sharding: 16 shards, `shard(key) = fnv32a(key) % 16`; config service is its own Raft group; **pull-based migration** with per-shard states `Serving / Pulling / BePulling / GCing`, one config change at a time (config N then N+1). Session (dedup) tables are per shard and migrate with the shard. | Standard design; own implementation; per-shard sessions keep exactly-once across moves. |
| D12 | Real-process cluster: plain OS processes on localhost pinned with `taskset`, **no Docker** in this repo. | Brief allows either; processes avoid image builds and cpuset plumbing. Docker is not needed for correctness or benchmarks. |
| D13 | Real-process faults: `kill -9` and restart, plus a fault-injecting transport wrapper (`transport/faulty`) controlled over an `Admin` gRPC service (block links between node pairs, symmetric or one-way, add delay). No iptables, no root. | Partitions without privileges; still exercises real gRPC and real disk. |
| D14 | Time constants (identical in sim and prod): tick 10 ms; election timeout uniformly random in [30, 60) ticks = 300-600 ms; heartbeat every 5 ticks = 50 ms. Configurable; E7 also runs [15, 30) ticks. | Host load is 15-40 so 150-300 ms risks spurious elections that would pollute benchmarks; both settings are reported. |
| D15 | Maelstrom v0.2.4 as an independent check (M7) using the system JDK 17 (`/usr/bin/java`); skipped, with the reason written in the README, if graphviz/gnuplot cannot be had without touching the shared env (then use a separate small conda env, never modify `swecy`). | JDK is already on the host; brief says Maelstrom only if easy. |

---

## 3. Architecture and components

```
                      +------------------- clients (Clerk) -------------------+
                      | sim: event-driven ClerkSM    prod: blocking wrapper   |
                      +----------------------+--------------------------------+
                                             | Request{client_id, seq, op}
        +------------------------------------v----------------------------------+
        | replica process / sim node                                               |
        |  shardkv.Server | kv.Server | shardctrler.Server   (StateMachine impls) |
        |            \          |          /                                      |
        |             rsm.Server  (pending-request table, applier, snapshot trigger)|
        |                        |                                                 |
        |             raft.Raft   (pure core: Tick/Step/Propose/Compact/Ready)      |
        |                        |                       |                          |
        |             storage.Storage            transport.Transport                |
        |             (WAL+snapshot | simstore)  (grpcnet | simnet | maelstromnet)  |
        +---------------------------------------------------------------------------+
```

Components (all under `internal/` unless stated):

- **`raft`**: the consensus core. Inputs: `Tick()`, `Step(*pb.Message)`, `Propose(data) (index, term, ok)`, `Compact(index, snapshotBytes)`. Output: `Ready()` returns `{Messages, CommittedEntries, Snapshot}` after making dirty state durable via `Storage.Sync()`; `Advance(Ready)` records what the application has applied. Details in section 5.
- **`storage`**: `Storage` interface (section 5.6); `wal` (disk) and `simstore` (in-memory with a durable/volatile split so a simulated crash can lose unsynced writes and tear the tail).
- **`transport`**: the `Transport` interface; `grpcnet`, `simnet`, `faulty` (wrapper), `maelstromnet` (M7).
- **`rsm`**: generic replicated-state-machine host. `Submit(cmd, reply)` proposes a command, remembers `(index, term) -> reply`, and calls `reply` when that index is applied (or with `ErrNotLeader` if a different term's entry shows up at that index or leadership is lost). Applies committed entries to a `StateMachine{Apply(cmd) result; Snapshot() []byte; Restore([]byte)}`, triggers `raft.Compact` when the log exceeds `snapshotThresholdBytes`.
- **`kv`**: state machine for one group: `map[key]{value, exists}` plus session table `clientID -> {lastSeq, lastResult}`. Replies only after apply, so a reply means "committed by a majority and fsynced on them".
- **`shardctrler`**: state machine holding the configuration history `[]Config{Num, Shards[16]gid, Groups map[gid][]Addr}`; commands `Join`, `Leave`, `Move`, `Query(num)`; deterministic rebalance (section 5.9).
- **`shardkv`**: state machine for one replica group of the sharded store; background tasks (poll controller, pull shards, GC) run from `Tick` on the leader only.
- **`client`**: `ClerkSM` event-driven client (leader cache, retry with the same `(client_id, seq)`, config refresh on `WRONG_GROUP`) and a blocking `Clerk` wrapper for production.
- **`sim`**: virtual clock, event heap, seeded PRNGs, `simnet`, fault scheduler, workload generator, history recorder, invariant checkers, trace hash.
- **`linz`**: Porcupine model for the KV (partitioned by key), history type, JSON history dump (for failing seeds) and checker wrapper with timeout.
- **`host`**: production runtime: one goroutine owns a replica; mailbox channel; real ticker; after every batch of events calls `Flush()`; gRPC server (`KV.Do`, `Ctrl.Do`, `ShardKV.Do`, `Raft.Stream`, `Admin`).
- **`cmd/kvserver`** (one replica of one group; flags `--group --id --peers --data --fsync --admin`), **`cmd/kvctl`** (ad-hoc client: get/put/append/cas/status/join/leave/move), **`cmd/bench`** (load generator and failover timer), **`cmd/chaos`** (real-process chaos runner with Porcupine), **`cmd/maelstrom-node`** (M7).

**Message flow, write path:** client -> leader `HandleClient` -> `rsm.Submit` -> `raft.Propose` (append to buffered storage) -> `Ready()` (one `Sync`, then `AppendEntries` to followers) -> follower appends, `Sync`, replies -> leader advances `commitIndex` (current-term rule) -> `CommittedEntries` -> `StateMachine.Apply` -> `reply`.

---

## 4. Data, targets and tools

There is no dataset: the workload is generated (seeded). What matters is the tool inventory; each item was checked reachable from this host on 2026-12-10 (HTTP 200).

| Item | Source | Size | Licence | Use | Fallback |
|------|--------|------|---------|-----|----------|
| Go modules grpc v1.85.1, protobuf v1.36.12, porcupine v1.3.1 | proxy.golang.org (already in module cache; `go mod verify` passes) | tens of MB | Apache-2.0 / MIT | runtime deps | vendor with `go mod vendor` if the proxy is down |
| protoc 37.0 linux-x86_64 | github.com/protocolbuffers/protobuf releases | ~3 MB | BSD-3 | code generation (only when `.proto` changes) | generated code is committed; protoc not needed to build |
| protoc-gen-go v1.36.12, protoc-gen-go-grpc v1.6.2 | `go install` from the Go proxy | small | BSD-3 / Apache-2.0 | code generation | same |
| Maelstrom v0.2.4 | github.com/jepsen-io/maelstrom releases | ~30 MB | EPL-1.0 | M7 only, downloaded to `tools/maelstrom/` (gitignored) | skip M7 and say so |
| JDK 17 | `/usr/bin/java` (system) | - | GPL+CE | runs Maelstrom | conda-forge openjdk in a separate env |
| graphviz, gnuplot | conda-forge, only if Maelstrom needs them | ~100-300 MB | various | Maelstrom plots | separate env `raft-kv-maelstrom`; never alter `swecy` |
| Raft paper, dissertation, Porcupine/Lowe/Horn-Kroening papers | raft.github.io, github.com/ongardie/dissertation, public papers | - | - | reading | - |

Disk: well under the 15 GB cap (Go build cache aside). Everything big (`data/`, WALs, raw histories, `store/`) is gitignored. Raw run outputs go to `results/raw/` (gitignored); summarised CSV/JSON goes to `results/` (committed, each < 1 MB).

Measured on this host while writing this spec: fsync of a 128-byte append on the root NVMe filesystem takes ~6.7 ms on average at load average ~40, so write latency in `--fsync=sync` mode will be disk-bound; this is why `--fsync=none` is a second series and why group commit matters.

---

## 5. Method

### 5.1 Raft core: state and rules (source: Ongaro and Ousterhout, "In Search of an Understandable Consensus Algorithm", USENIX ATC 2014, Figure 2, sections 5.1-5.4, 7, Figure 13; extended version raft.pdf)

Persistent: `currentTerm`, `votedFor`, `log[]`, snapshot `(lastIncludedIndex, lastIncludedTerm, data)`. Volatile: `commitIndex`, `lastApplied`; leader: `nextIndex[]`, `matchIndex[]`. Indices start at 1; the log slice stores entries after `snapIndex`; helper `term(i)` handles `i == snapIndex`.

Every handler carries a comment `// Fig.2 <RPC> receiver impl. <n>` (or `Rules for Servers`, `Followers`, `Candidates`, `Leaders`) for each rule it implements. Rules to implement exactly:

**All servers.** If an RPC request or response carries term `T > currentTerm`: `currentTerm = T`, `votedFor = nil`, become follower (persist). A message with `T < currentTerm` gets a rejection with the current term (requests) or is ignored (responses). Apply `lastApplied+1..commitIndex` in order.

**Follower.** Election timer counts ticks since the last valid `AppendEntries` from the current leader or the last vote *granted*; on expiry become candidate.

**Candidate.** Increment `currentTerm`, `votedFor = self`, reset timer (new random timeout from the node's seeded PRNG), send `RequestVote` to all peers; majority of votes (self included) -> leader; valid `AppendEntries` with term >= currentTerm -> follower; timeout -> new election. A single-node group elects itself immediately.

**RequestVote receiver.** 1. Reject if `term < currentTerm`. 2. Grant if `votedFor` is nil or the candidate **and** the candidate's log is at least as up-to-date (compare last term, then last index) (section 5.4.1). Granting persists `votedFor` and is sent only after `Sync`.

**AppendEntries receiver.** 1. Reject if `term < currentTerm`. 2. Reject if the log has no entry at `prevLogIndex` with `prevLogTerm`; reply with `conflict_index`/`conflict_term` (section 5.3 note: on a term mismatch return the term and the first index of that term; if the log is too short return `conflict_index = lastIndex+1`, `conflict_term = 0`). 3. If an existing entry conflicts with a new one (same index, different term) delete it and everything after it. **Only then**; never truncate when entries already match (a delayed or duplicated message must not erase newer entries). 4. Append entries not already in the log. 5. If `leaderCommit > commitIndex`: `commitIndex = min(leaderCommit, index of last new entry)` (use `prevLogIndex + len(entries)` as the index of the last new entry, not `lastIndex`). Reply `success` with `match_index = prevLogIndex + len(entries)` after `Sync`. Entries at or below `snapIndex` in a message are skipped.

**Leader.** On election: append a **no-op entry** of the new term (required to commit older-term entries safely, Figure 8, and to anchor ReadIndex), set `nextIndex[i] = lastIndex+1`, `matchIndex[i] = 0`, send heartbeats. `Propose` appends locally and marks followers for replication. Replication per follower: send entries from `nextIndex` (at most `MaxEntriesPerMsg` = 256 entries and `MaxBytesPerMsg` = 1 MiB), then optimistically advance `nextIndex` to the last sent index + 1 (pipelining); on success set `matchIndex = max(matchIndex, match_index)`, `nextIndex = max(nextIndex, match_index+1)`; on rejection set `nextIndex` from the conflict hint (`conflict_term` found in the leader log: one past the leader's last entry of that term; otherwise `conflict_index`), never below `matchIndex+1`. Heartbeat tick retransmits from `nextIndex = matchIndex+1` for peers that have not acknowledged recently, so lost messages are repaired; handlers are idempotent so duplicates are harmless. Responses whose term differs from `currentTerm`, or that arrive when not leader, are ignored.
**Commit rule (Fig.2 Leaders, last bullet + section 5.4.2):** find the largest `N > commitIndex` such that a majority has `matchIndex >= N` **and** `log[N].term == currentTerm`; the leader's own `matchIndex` is its *durable* last index (it counts itself only after `Sync`). Entries from earlier terms commit only indirectly.

**InstallSnapshot (Fig.13, simplified to one chunk).** The leader sends `InstallSnapshot` when `nextIndex[i] <= snapIndex`; the whole snapshot travels in one message (deviation from Figure 13: no `offset`/`done`; limit gRPC message size to 64 MiB and document it). Receiver: reject if `term < currentTerm`; ignore (but ack) if `snapIndex <= commitIndex`; if the log has an entry at `snapIndex` with `snapTerm`, keep the suffix after it, otherwise discard the whole log (Fig.13 rules 6-7); persist snapshot and log atomically, set `commitIndex = lastApplied = snapIndex`, surface the snapshot in `Ready` for the state machine to restore. Reply with `match_index = snapIndex`.

**Compaction.** `Compact(index, data)` requires `index <= lastApplied` and `index <= commitIndex`; it persists the snapshot, drops `log` through `index`, remembers `(snapIndex, snapTerm)`. The service (rsm) calls it when `Storage.LogBytes() > snapshotThresholdBytes`.

**Timers.** `Tick()` increments counters only; randomness comes from the `*rand.Rand` passed in `Config` (PCG seeded from the run seed and node id). Timeouts re-randomised on every reset.

### 5.2 Persist-before-respond, group commit

`Raft` buffers storage writes (`SetHardState`, `Append`, `SaveSnapshot`) and sets a dirty flag. `Ready()` first calls `Storage.Sync()` if dirty (one fsync for the whole batch), **then** releases outgoing messages and committed entries. Because responses and votes are only released after `Sync`, every acknowledgement implies durability (Figure 2: "persistent state ... updated on stable storage before responding to RPCs"). The host drains up to 64 queued events before each `Ready()`, so concurrent proposals share an fsync. Mutant M5 removes this `Sync`.

### 5.3 WAL format (`internal/storage/wal`)

File `wal` = sequence of records `[len u32 LE][crc32c u32 LE][type u8][payload]`, `crc` over `type||payload`. Types: `HARDSTATE{term, vote}`, `ENTRIES{prevIndex, entries...}` (truncate-then-append semantics), `SNAPSHOT_META{index, term}`. `snapshot` file: `[crc32c][index][term][data]`, written to `snapshot.tmp`, fsync, rename, fsync of the directory. Recovery replays records in order and stops at the first record with a short read or bad CRC (torn tail), truncating the file there. Log compaction rewrites the WAL (`wal.new` containing the hard state, snapshot meta and retained entries, fsync, rename, directory fsync). A Go native fuzz test feeds arbitrary bytes and bit-flipped real WALs: recovery never panics and always returns a prefix of the original records.

### 5.4 Simulator (source of ideas: FoundationDB deterministic simulation talk, TigerBeetle VOPR, Jepsen; code is my own)

- **Time:** `int64` nanoseconds of virtual time; event heap ordered by `(time, seq)`. Nothing in `sim` reads the wall clock.
- **Randomness:** one master `PCG(seed)`; independent derived streams for network, faults, workload, per-node timers (stream id = hash of a purpose string), so adding a draw in one place does not shift the others.
- **Network (`simnet`):** per-message latency uniform in `[lo, hi]` (default 0.5-5 ms) with rare spikes up to 2 s, independent delays so messages reorder; drop probability, duplicate probability; partitions (random bipartition, isolate-current-leader, one-way link cuts) opened and healed on a schedule; every message is marshalled and unmarshalled; messages to a crashed node are discarded on delivery.
- **Nodes:** crash (volatile state and in-flight timers lost; `simstore` keeps synced data and a random-length prefix of unsynced data, optionally a torn last record), restart after a random delay from storage; whole-cluster power loss; pause (node frozen 0-1 s while its inbox queues, models GC stalls); per-node clock rate skew 1 +/- 10 % (tick period varies).
- **Fault profiles** (a test parameter: every seed is run under every profile, reported per profile; the 3- vs 5-node size alternates with the seed's parity): `calm` (no drops, no faults, sanity), `lossy` (drop/dup/reorder only), `partitions` (partitions only), `crashes` (crashes/restarts/power loss only), `chaos` (everything).
- **Run shape:** 2 s warm-up; 30 s of fault activity (fault events every 0.5-3 s); then heal everything, restart all nodes, and run until all clients complete or 60 s virtual (liveness failure).
- **Clients:** 5-8 closed-loop clients, 4-8 keys (tiny key space to force concurrency), mixed `Get/Put/Append/CAS`, think time 0-50 ms; each retries with the same `(client_id, seq)` until it gets an answer, so every logical operation completes after the final heal.
- **Trace hash:** FNV-1a over `(time, event kind, node, message digest)` for every event; same seed must give the same hash (determinism test).
- **Seeds:** tests read `RAFTKV_SEEDS` (default 25 for `go test ./...`; 500 or more for the full suite) and run seeds `1..S`; `testdata/regress_seeds.json` lists `{test, seed, note}` for every past failure and is always run. A failing run writes its seed, profile, history JSON and trace tail to `results/raw/failures/` and prints the one-line reproduce command.

### 5.5 Invariant checkers (run inside the simulator on every event unless noted)

| Property | Check |
|----------|-------|
| Election safety | global map `term -> leader id`; a second distinct leader for one term fails. |
| Leader append-only | a leader's log never shrinks or changes an existing entry while it stays leader in the same term. |
| Log matching | whenever a node's log changes: for each other node, if `(index, term)` equal at some index then all earlier entries equal (checked with per-node cumulative hash of `(index, term, data-digest)`; full pairwise check at end of run). |
| Leader completeness | global ledger of committed entries `(index, term, digest)` recorded the first time any node commits them; when a node becomes leader its log must contain every ledger entry (up to snapshot boundary). |
| State machine safety | on apply of index `i` a node's entry must equal the ledger entry for `i`; applied indices are contiguous and monotonic per node. |
| Monotonicity | `currentTerm` and `commitIndex` never decrease, across restarts too. |
| Durability of acks | after a restart, a node's recovered log must contain every entry for which it had sent a success `AppendEntries` reply (`match_index`) in a previous life (catches M5). |
| Liveness | after the final heal with a majority up, a leader exists and a client write completes within 10 s virtual; all clients finish within 60 s virtual. |
| Linearizability | Porcupine on the recorded history (5.7). |

### 5.6 Interfaces (fixed names, so later steps can rely on them)

```go
// internal/storage
type Storage interface {
    Load() (State, error)                          // hard state, snapshot (meta+data), entries after snapshot
    SetHardState(term, votedFor uint64)            // buffered
    Append(prevIndex uint64, ents []*pb.Entry)     // buffered; truncate after prevIndex, then append
    SaveSnapshot(meta SnapMeta, data []byte, keepSuffix bool) // buffered
    Sync() error                                   // makes everything buffered so far durable
    LogBytes() int
}
// internal/raft
func New(cfg Config) (*Raft, error)  // Config{ID, Peers (sorted, includes self), ElectionTicks [2]int, HeartbeatTicks int, MaxEntriesPerMsg, MaxBytesPerMsg int, Rand *rand.Rand, Storage}
func (r *Raft) Tick()
func (r *Raft) Step(m *pb.Message)
func (r *Raft) Propose(data []byte) (index, term uint64, ok bool)
func (r *Raft) Compact(index uint64, snapshot []byte) error
func (r *Raft) Ready() (Ready, bool)   // Ready{Messages []*pb.Message; Committed []*pb.Entry; Snapshot *SnapshotRestore}
func (r *Raft) Advance(Ready)
func (r *Raft) Status() Status         // role, term, leader id, commit, applied, snapIndex
// internal/transport
type Transport interface { Send(to Addr, env *pb.Envelope) }   // Addr = "g<group>/n<id>"
// internal/rsm
type StateMachine interface { Apply(cmd []byte) []byte; Snapshot() []byte; Restore([]byte) error }
func (s *Server) Submit(cmd []byte, reply func(result []byte, err Err))
```

Proto messages (`proto/raftkv.proto`): `Entry{index, term, type (NOOP|COMMAND), data}`; `Message{type, from, to, term, prev_log_index, prev_log_term, entries, leader_commit, success, match_index, conflict_index, conflict_term, last_log_index, last_log_term, vote_granted, snap_index, snap_term, snap_data}` with types `REQUEST_VOTE, VOTE_RESP, APPEND, APPEND_RESP, INSTALL_SNAPSHOT, INSTALL_SNAPSHOT_RESP`; `Envelope{group, from, to, oneof{raft Message, fetch_shard, fetch_shard_resp, delete_shard, delete_shard_resp, client Request, client Response}}`; `Request{client_id, seq, op, key, value, expect, create}`; `Response{err (OK, NOT_LEADER, WRONG_GROUP, NOT_READY, NO_KEY, CAS_FAILED, TIMEOUT), value, found, leader_hint}`; controller commands `Join/Leave/Move/Query`.

### 5.7 KV service semantics and the Porcupine model (sources: Herlihy and Wing 1990; Anish Athalye, Porcupine and "Testing Distributed Systems for Linearizability"; Lowe 2017, "Testing for Linearizability"; Horn and Kroening 2015 for P-compositionality)

- **Exactly-once:** each client has a random 64-bit `client_id` and a monotonically increasing `seq`, one outstanding request at a time. The state machine keeps `sessions[clientID] = {lastSeq, lastResult}` (per shard in the sharded store). On apply: `seq < lastSeq` -> ignore (stale retransmission, client has moved on); `seq == lastSeq` -> return the cached result without re-applying; `seq > lastSeq` -> apply and cache. The session table is part of the snapshot. Limit: the table is never expired (documented).
- **Replies:** after apply; `NOT_LEADER` with a hint when not leader or when leadership/term changed under a pending request; the client retries the same `(client_id, seq)` elsewhere.
- **Model:** Porcupine `Model` with `Partition` by key (sound because each key is an independent register, Horn and Kroening). State `(value string, exists bool)`. Input `{kind: Get|Put|Append|CAS, key, value, expect, create}`; output `{value, found, result: OK|NO_KEY|CAS_FAILED}`. `Get` must return the state; `Put` sets; `Append` concatenates (creates if missing); `CAS` per D10. `Equal` compares states; `DescribeOperation` and `DescribeState` set for the HTML visualisation of failures.
- **History recording:** `Call` = virtual (or wall) time of the first send of the logical operation; `Return` = time the first success response is received by the client. Operations that never complete in a bounded run get `Return = math.MaxInt64` (pending). Retries are one operation, not several. Timestamps from the sim clock or, in real-process runs, a monotonic clock read in the single chaos-runner process (clients are goroutines of that process so the clock is shared).
- **Checking:** `porcupine.CheckOperationsTimeout(model, history, 30*time.Second)`; results `Ok`, `Illegal`, `Unknown` are counted separately. Only `Ok` counts towards [N]; `Unknown` is reported and the seed re-run with a smaller workload; `Illegal` is a test failure, dumps the history JSON and the Porcupine HTML visualisation to `results/raw/failures/`.

### 5.8 Snapshots in the KV (section 7 of the Raft paper)

The service snapshots when `Storage.LogBytes() > snapshotThresholdBytes` (default 1 MiB in prod; **4 KiB in the simulator** so compaction and InstallSnapshot happen constantly). The snapshot is a deterministic encoding of the map (sorted keys) and the session table. Lagging-follower test: isolate a follower, run enough traffic to compact past its `nextIndex`, heal, assert it converges by `InstallSnapshot` (counted via a status counter) and its state hash equals the leader's.

### 5.9 Controller and rebalance (own design)

`Config{Num, Shards [16]gid, Groups map[gid][]Addr}`; `Num 0` has all shards on `gid 0` (unassigned). `Join(map gid->servers)`, `Leave([]gid)`, `Move(shard, gid)`, `Query(num)` (`num == -1` or too large -> latest). Each of Join/Leave creates `Num+1`. Rebalance: groups sorted by gid; targets are `floor(16/G)` with the `16 mod G` groups that hold the most shards today (ties: lower gid) getting one more (step 3: this choice, not "first by gid", is what makes the movement provably minimal; the property test brute-forces it); shards owned by removed/unassigned groups, then the highest-numbered shards of over-target groups, move to the group furthest under target (ties by gid). Deterministic (no map iteration order), balanced (`max - min <= 1`) and minimal-movement; a property test over random Join/Leave/Move sequences checks all three. Controller commands go through the same `(client_id, seq)` dedup.

### 5.10 Sharded KV and migration (own design; the pull approach is the standard one for this problem)

Per group state: `cur Config`, `prev Config`, per-shard `{state, kv map, sessions}`. States: `Serving`, `Pulling` (this group owns it in `cur` but still needs the data from the previous owner), `BePulling` (not owner any more, data kept until the new owner confirms), `GCing` (data received, previous owner must be told to delete). Rules:
1. The leader polls the controller with `QUERY_LOCAL(cur.Num+1)` (answered from any controller replica's own copy, no log write; configurations are immutable) only when **every** shard is `Serving` (or unowned); one config at a time guarantees a migration chain never skips.
2. A new config is applied by log entry `Reconfig{cfg}`; for each shard that changes owner: new owner -> `Pulling` (or directly `Serving` if the previous owner was `gid 0`/none), old owner -> `BePulling`.
3. For each `Pulling` shard the new owner's leader sends `FetchShard{cfgNum, shard}` to the old group (try each server; only a leader whose own `cur.Num >= cfgNum` and whose shard is `BePulling` replies, with the shard's kv map and session table). On receipt the leader proposes `InstallShard{cfgNum, shard, data, sessions}`; applied only if `cfgNum == cur.Num` and the shard is still `Pulling`; it becomes `GCing`.
4. For each `GCing` shard the new owner sends `DeleteShard{cfgNum, shard}` to the old group; old group proposes `DeleteShard`, drops the data (state -> unowned) and acks; on ack the new owner proposes `ConfirmGC` -> `Serving`.
5. Client ops: key's shard `Serving` in `cur` -> apply; owned but `Pulling/GCing`-pending -> `NOT_READY` (client retries later); not owned -> `WRONG_GROUP` (client refreshes config from the controller and re-routes). `GCing` shards already serve (data is present); only `Pulling` blocks.
6. Everything that changes state is a log entry applied deterministically; background RPCs are only *triggers* and are idempotent (guarded by `cfgNum` and shard state).
Fallback if time is short (brief): ship controller + static sharding (all `Join`s before traffic, no `Reconfig` after) and say in the README exactly what is missing.

---

## 6. Repo layout

```
raft-kv/
  SPEC.md  PROGRESS.md  DESIGN.md  README.md  LICENSE  .gitignore
  go.mod  go.sum
  proto/raftkv.proto
  cmd/kvserver  cmd/kvctl  cmd/bench  cmd/chaos  cmd/maelstrom-node
  internal/pb/            generated, committed
  internal/raft/          core (+ mutation_off.go / mutation_on.go, build tag "mutants")
  internal/storage/       storage.go  wal/  simstore/
  internal/transport/     transport.go  grpcnet/  faulty/  maelstromnet/
  internal/rsm/  internal/kv/  internal/shardctrler/  internal/shardkv/  internal/client/
  internal/sim/           clock, simnet, faults, workload, checkers, runner
  internal/linz/          Porcupine model, history, check
  internal/host/          production runtime (mailbox goroutine, gRPC server, admin)
  testdata/regress_seeds.json
  scripts/                gen_proto.sh  lint_determinism.sh  run_tests_full.sh  run_bench.sh
                          run_chaos.sh  run_maelstrom.sh  make_plots.py  requirements.txt
  tools/                  tools.go  versions.env  (protoc/ and maelstrom/ downloaded, gitignored)
  results/                *.csv *.json *.png (committed summaries);  results/raw/ gitignored
  docs/                   (extra notes, optional)
```

Mutation mechanism: `internal/raft/mutation_off.go` (`//go:build !mutants`) declares `const Mutant = ""`; `mutation_on.go` (`//go:build mutants`) declares `var Mutant = os.Getenv("RAFTKV_MUTANT")`. Code guards a deliberate bug with `if Mutant == "M3" { ... }`; in a normal build the constant folds away. `kv`, `shardkv`, `rsm` use the same `raft.Mutant` value.

---

## 7. Milestones with measurable acceptance checks

Every milestone ends with a commit (Conventional Commits, no trailers). "Full suite" means `RAFTKV_SEEDS=500` run as `taskset -c 0-2 go test -p 3 -parallel 3 ./...`. Static checks that must pass at every milestone: `gofmt -l .` empty, `go vet ./...` clean, `scripts/lint_determinism.sh` clean.

**M1 Raft core + storage + transports.**
- `internal/raft` implements 5.1-5.2; every Figure 2 rule has a comment reference; `DESIGN.md` explains the state machine, persistence points and deviations.
- `storage/wal` + `simstore`; `transport` interface; `simnet` (basic) and `grpcnet`.
- Checks: (a) unit tests per handler (vote granting rules, AppendEntries truncate/no-truncate, commit rule with a Figure 8 scenario, conflict-hint backtracking) all pass; (b) WAL: crash-recovery test, fuzz test runs 60 s with 0 failures, torn-tail test; (c) a 3-node cluster over `grpcnet` on localhost elects a leader within 3 s and replicates 1000 proposals, same logs on all nodes; (d) `scripts/lint_determinism.sh` passes.

**M2 Deterministic simulator and safety tests.**
- `internal/sim` per 5.4, checkers per 5.5, mutation hooks for M1-M6 (Raft/storage mutants) per section 9 table.
- Checks: (a) tests `TestElectionSafety`, `TestLogMatching`, `TestLeaderCompleteness`, `TestStateMachineSafety`, `TestDurabilityOfAcks`, `TestLiveness` each run **>= 500 seeds x 5 profiles** (>= 2500 runs each; if CPU forces a cut, never below 500 seeds for `chaos` and 100 for the others; the exact count is printed and written to `results/safety.csv`) with 0 failures; (b) `TestDeterminism`: 200 seeds run twice, identical trace hashes; (c) mutants M1-M6 (build tag `mutants`): each is detected by at least one safety test within the first 500 seeds; seeds-to-first-detection written to `results/mutants.csv`; (d) full safety suite wall time <= 15 min on cores 0-2.

**M3 KV service, exactly-once, linearizability checking.**
- `rsm`, `kv`, `client`, `linz`; sim workload with `Get/Put/Append/CAS`; session dedup.
- Checks: (a) `TestLinearizableKV`: **>= 1000 histories total** (3-node and 5-node groups, all five profiles), every one `Ok` under Porcupine (0 `Illegal`; `Unknown` count reported, target 0); (b) mutants M7 (no dedup) and M9 (Get served from leader's local state) each produce an `Illegal` history within 500 seeds, seeds recorded; (c) at least 20 % of histories contain a client retry that crossed a leader change (counter reported); (d) histories sizes and checker time distribution written to `results/linearizability.csv`.

**M4 Snapshots and log compaction.**
- `raft.Compact`, `InstallSnapshot`, snapshot in `kv`, tiny threshold in the simulator.
- Checks: (a) `TestSnapshotCatchUp`: >= 200 seeds, a partitioned follower rejoins after the leader compacted past it, converges through `InstallSnapshot`, state hash equals the leader's; (b) `TestLinearizableKV` re-run with the 4 KiB threshold: >= 500 additional `Ok` histories with >= 1 compaction per run (counter); (c) crash during snapshot write/WAL rewrite leaves a recoverable directory (test with `simstore` crash points and with the real WAL by killing at each step via an injected hook); (d) mutant M8 detected within 500 seeds; (e) `go test` of the real WAL: log size stays below threshold + one batch under a 100k-op load.

**M5 Sharding.**
- `shardctrler`, `shardkv`, sharded clerk, multi-group sim topology (controller group of 3 plus 3 replica groups of 3).
- Checks: (a) rebalance property test (balanced, minimal movement, deterministic) 10000 random sequences pass; (b) `TestShardedLinearizable`: >= 300 histories where `Join/Leave/Move` fire during traffic, crashes and partitions on, every one `Ok`; at least 90 % of runs complete >= 1 migration (counter); (c) `TestMigrationNoLoss`: after reconfigurations every acknowledged Put is readable; no shard is served by two groups at the same config number (checker); (d) mutant M10 (sessions not transferred) detected; (e) if schedule slips, fallback in 5.10 is used and the shortfall is stated in PROGRESS.md and the README.

**M6 Production runtime, real-process chaos, benchmarks.**
- `internal/host`, `cmd/kvserver`, `cmd/kvctl`, `cmd/bench`, `cmd/chaos`, `scripts/run_*.sh`, plots.
- Checks: (a) `scripts/run_chaos.sh`: **>= 30 real-process runs** (5-node group, `kill -9` of random nodes including the leader, link blocking via `Admin`, restarts, 60 s per run), every history `Ok`; plus >= 10 real-process sharded runs (controller 3 + 2 groups x 3); (b) benchmarks per section 9 E6/E7 complete and write `results/bench.csv`, `results/failover.csv`, `results/system.txt` (CPU model, cores used, kernel, Go version, fsync probe, load average per run); (c) key plot `results/throughput_latency.png` generated by `scripts/make_plots.py` from the CSV; (d) `go test -race` on `internal/host`, `internal/transport/...` clean (if the race detector builds; else say so).

**M7 Optional: Maelstrom `lin-kv`.** `cmd/maelstrom-node` runs a 3-node Raft group over Maelstrom's network; `scripts/run_maelstrom.sh` runs `maelstrom test -w lin-kv --bin ... --node-count 3 --time-limit 60 --concurrency 4n --nemesis partition --nemesis-interval 5 --rate 50` at least 10 times (partition, then partition + kill); all report `:valid? true`. Result counts go to `results/maelstrom.csv`. If JDK/graphviz/gnuplot cannot be made to work in <= 30 minutes of effort, skip, write the reason in the README "limits", and mark the milestone skipped in PROGRESS.md.

**M8 README and docs.** README: results table first, Mermaid architecture diagram, the key plot, method, test strategy, one real failure story (seed, symptom, root cause, fix, regression seed in `testdata/regress_seeds.json`), "What didn't work" with numbers, reproduce steps with generic commands, limits. `DESIGN.md` finalised. Every number in the README traces to a file under `results/` and the README names the command that wrote it. Check: a script `scripts/check_readme_numbers.sh` (grep every number tagged `<!-- r:file:key -->`) or, if the builder prefers, a manual table in PROGRESS.md mapping each README number to its file.

---

## 8. Measurement plan for the CV bullet placeholders

**[N] = number of randomized runs whose Porcupine check returned `Ok`.**
- Source: `results/linearizability.csv` (one row per run: kind `sim|real|sharded-sim|sharded-real`, seed, profile, nodes, ops, keys, checker result, checker ms) written by `go test` (`TestLinearizableKV`, `TestShardedLinearizable`) and `cmd/chaos`.
- Count only `Ok`. Report `N_sim` and `N_real` separately in the README and use their sum in the bullet only if the bullet names both ("... across N randomized simulated and real-process runs"). `Unknown` runs are listed, never counted. Any `Illegal` in the final committed run means the bullet cannot claim a pass: fix the bug or reword.
- Command: `RAFTKV_SEEDS=<S> go test ./internal/sim/... -run 'Linearizable' -count=1` and `scripts/run_chaos.sh`. Target: N_sim >= 1000 (cheap) plus 300 sharded; N_real >= 30 plus 10 sharded.

**[X] ops/s and [Y] ms p99 on a 5-node cluster.**
- Fixed headline definition, decided now, before any result: 5 replica processes of one group, **`--fsync=sync`**, 128-byte values, 10 000 uniformly random keys, **write-heavy mix (90 % Put, 10 % Get)**, localhost gRPC, servers pinned to cores 0-1 and the load generator to core 2.
- Step 1 (peak): closed-loop sweep over client concurrency {1, 4, 16, 64, 256}, 5 s warm-up + 30 s measure per point, 3 repetitions interleaved across configurations; peak throughput = best point's median.
- Step 2 (headline latency): open-loop run at a fixed arrival rate equal to 70 % of the peak, latency measured from the *intended* send time (so a stall is not hidden by coordinated omission), 60 s, 3 repetitions. **[X] = achieved throughput of that run (median), [Y] = its p99 latency** (median of the repetitions; range reported).
- The bullet is reworded to state the conditions ("on a 5-process localhost cluster, durable fsync, write-heavy mix, 70 % of peak load"); if the read-heavy or no-fsync numbers are better they are reported in the table but are not the headline. If the host load average makes runs unstable (relative spread of p99 across repetitions > 50 %), say so and report the median with the full range rather than the best run.
- Command: `scripts/run_bench.sh` -> `results/bench.csv`; the headline row is flagged `headline=1`.

**Other claims in the bullet.** "log compaction, snapshots" -> M4 checks and the counter of `InstallSnapshot` events in `results/safety.csv`. "Sharded" -> M5 checks and migration counter. "Leader election" -> E1/E7 results.

**Reword rules if a placeholder cannot be measured:** no result file -> drop the clause; `Unknown` or timeout-heavy checks -> report the checked subset only; no real-process Porcupine runs -> say "simulated" explicitly; performance unstable -> give a range with the load average instead of a single figure.

---

## 9. Experiments, results table, key plot

**Experiments matrix**

| ID | Question | Setup | Sample size | Output |
|----|----------|-------|-------------|--------|
| E1 | Do the Raft safety properties hold under faults? | sim, 3 and 5 nodes, 5 profiles, invariant checkers | >= 500 seeds per test per profile (3 and 5 nodes alternate by seed) | `results/safety.csv` (test, profile, nodes, runs, failures, leader elections, commits, snapshots, drops, crashes, partitions) |
| E2 | Would the tests catch real bugs? | mutants M1-M10, build tag `mutants`, 500 seeds each | 10 mutants | `results/mutants.csv` (mutant, detecting test, seeds to first detection, detected yes/no) |
| E3 | Is the KV linearizable under faults? | sim, Porcupine per run, 3 and 5 nodes | >= 1000 histories (+ >= 500 with tiny snapshot threshold) | `results/linearizability.csv` |
| E4 | Does a lagging follower catch up via InstallSnapshot? | sim, partition a follower, compact, heal | >= 200 seeds | rows in `safety.csv` |
| E5 | Does it hold in real processes with real disk? | `cmd/chaos`, 5 nodes, kill -9 + link faults, 60 s each | >= 30 runs (+ >= 10 sharded) | `results/linearizability.csv` (kind=real) |
| E6 | Throughput and latency | 3 and 5 nodes x {read-heavy 90 % Get / write-heavy 90 % Put} x fsync {sync, none} x concurrency {1,4,16,64,256}, 128 B values (plus a 1 KiB write-heavy series at concurrency 64), closed loop; plus open-loop headline runs | 3 reps, interleaved | `results/bench.csv` |
| E7 | Failover time | kill -9 the leader of a quiescent-then-loaded cluster, measure time from kill to first committed write (client loops Put with 200 ms timeout); election timeout [300,600) ms and [150,300) ms; also the same in the simulator (virtual time) | 20 kills per config, 3 and 5 nodes | `results/failover.csv` |
| E8 (optional) | Does ReadIndex beat log reads, and is it still linearizable? | `--read-mode=readindex`, read-heavy mix, plus Porcupine sim runs | 3 reps; >= 300 histories | rows in `bench.csv`, `linearizability.csv` |
| E9 (optional) | How much does a rejoining partitioned node disturb the leader without PreVote? | sim, partition one node for 10 s, heal, count term bumps and leader changes | 200 seeds | `results/prevote_disruption.csv` ("what didn't work" candidate) |
| E10 (optional, M7) | Independent check | Maelstrom lin-kv | >= 10 runs | `results/maelstrom.csv` |

**Mutant table (E2).** M1 `votedFor` not persisted; M2 `currentTerm` not persisted; M3 leader commits an earlier-term entry by counting replicas (Figure 8); M4 follower truncates its log on every AppendEntries regardless of match; M5 responses released before `Sync`; M6 vote granted without the up-to-date check; M7 no `(client_id, seq)` dedup; M8 InstallSnapshot always discards the log suffix / wrong `lastIncludedTerm`; M9 Get served from the leader's local map without the log; M10 sessions not transferred with a migrating shard. Expected detectors: M1/M2/M6 election safety or leader completeness, M3/M4/M5 state-machine safety or durability, M7/M9/M10 Porcupine, M8 log matching or Porcupine. A mutant not detected within 500 seeds means the test is too weak: strengthen the workload or checker and record it in "What didn't work" if relevant.

**Results table columns (README, first thing).**
- Correctness: `suite | environment (sim/real) | nodes | runs | faults | result (Ok/Illegal/Unknown) | notes`.
- Mutants: `mutant | bug | detected by | seeds to detection`.
- Performance: `cluster | mix | fsync | clients | throughput ops/s (median, min-max) | p50 ms | p99 ms | p99.9 ms | reps | load avg during run`.
- Failover: `cluster | election timeout | kills | median ms | min | max | p95`.
- Every table has a line under it naming the machine (CPU model, 3 pinned cores, shared host), the command, and the date.

**Key plot.** `results/throughput_latency.png`: x = achieved throughput (ops/s), y = p99 latency (ms, log scale), one curve per `{3-node, 5-node}` x `{fsync sync, none}` for the write-heavy mix, markers at each concurrency, error bars = min-max over repetitions, the headline open-loop point highlighted. Second panel: same for the read-heavy mix. Secondary figure `results/failover.png`: failover time distribution (violin or histogram) for the two election-timeout settings.

---

## 10. Resource plan (cores 0-2 only, RAM <= 12 GB, disk <= 15 GB)

- All work under `taskset -c 0-2`; `GOMAXPROCS=3`; `go build -p 3`; `go test -p 3 -parallel 3`. Simulator runs are single-goroutine and CPU-bound; expected 30-100 ms of wall time per run, so ~2500 runs per test x 6 safety tests fit in ~10 minutes on 3 cores; Porcupine checks (<= 600 ops per run, partitioned by key, 30 s cap) are small.
- Long jobs (> 2 min: full seed sweeps, chaos, benchmarks, Maelstrom) run with `setsid nohup ... > logs/<name>.log 2>&1 &` and are polled; none is left running when a step ends unless PROGRESS.md says why.
- Real-process benchmark layout: replica processes `taskset -c 0,1`, load generator `taskset -c 2`; WAL directories under `data/` (gitignored); at most 5 replica processes at a time (chaos sharded runs: 9 low-load processes). RAM per replica is a few tens of MB.
- Timing discipline: median plus min-max over >= 3 repetitions interleaved across configurations; `uptime` load average recorded next to every timing number; a fsync probe (`scripts/fsync_probe` or the Go test helper writing `.fsync_probe`, gitignored) recorded in `results/system.txt`.
- Disk: WALs are deleted after each run; `results/raw/` capped by deleting passing histories (keep only failing ones and a 10-run sample).
- Network: only the downloads listed in section 4, from official hosts, cached under `tools/` (gitignored).

---

## 11. Risks

| Risk | Mitigation |
|------|------------|
| Determinism leaks (map iteration order, goroutines, wall clock) make seeds irreproducible | D2; `lint_determinism.sh`; `TestDeterminism` on 200 seeds; iterate sorted slices only; snapshots encode sorted keys. |
| Porcupine blows up on long, highly concurrent per-key histories | tiny key space but bounded ops per run (<= 600), <= 8 clients, 30 s timeout, `Unknown` reported not counted; shrink workload on `Unknown`. |
| Fsync on a loaded shared NVMe (~7 ms) dominates and is noisy | group commit; `--fsync=none` series; report fsync probe and load average; interleaved repetitions. |
| 5 server processes + load generator on 3 cores: contention, not protocol, limits throughput | state it next to the numbers; claims are relative (3 vs 5, sync vs none) and absolute figures are labelled "localhost, 3 shared cores". |
| Spurious elections under host load disturb benchmarks and chaos | election timeout 300-600 ms default; count elections during each benchmark run and report. |
| Simulator passes but is too gentle (tests too weak) | mutants M1-M10 must be detected; fault profiles include power loss with torn writes and clock skew. |
| Sharded migration is the most intricate part and may slip | M5 fallback to controller + static sharding, said plainly (5.10). |
| Real-process partitions are only application-level (no iptables) | documented; the simulator covers partitions at message level, real runs cover crashes, restarts, real fsync and real gRPC. `kill -9` is a process crash, not power loss; unsynced-write loss is simulated only. |
| Go 1.27 toolchain or the race detector misbehaves | pin versions in `go.mod`; if `-race` cannot build, skip and say so. |
| Maelstrom needs graphviz/gnuplot | M7 optional; separate env, never modify `swecy`; skip with reason otherwise. |
| Unbounded session table and no log-size cap on a single snapshot message | listed under limits; gRPC message limit 64 MiB. |

**Limits to state in the README:** fixed membership (no dynamic reconfiguration), no PreVote/CheckQuorum, reads go through the log (unless E8), no cross-shard transactions, sessions never expire, single-chunk InstallSnapshot, localhost benchmarks on a shared 3-core slice.

---

## 12. Build steps

Each step: work on `main`, commit per milestone, update PROGRESS.md at the end (what is done, numbers, deviations in "Decisions"). Step n starts from the committed state of step n-1; do not redo committed work.

### Step 1: Raft core, storage, transports, simulator and safety tests (M1 + M2)
**Goal.** A correct Raft core that is provably safe under random faults, with the deterministic simulator in place.
**Work.** Proto + `scripts/gen_proto.sh` + generated code; `internal/raft`, `storage` (`wal`, `simstore`), `transport` (`simnet`, `grpcnet`, `faulty`), `internal/sim` (clock, network, fault scheduler, invariant checkers, trace hash, seed/regression machinery), mutation hooks M1-M6, `DESIGN.md` (first version), `scripts/lint_determinism.sh`. Raft test client in the sim proposes opaque commands (the KV comes next).
**Acceptance.** All M1 and M2 checks in section 7: handler unit tests; WAL fuzz 60 s clean; 3-node gRPC cluster elects within 3 s and replicates 1000 entries; six safety tests x 500+ seeds x 5 profiles with 0 failures and counts in `results/safety.csv`; `TestDeterminism` on 200 seeds; mutants M1-M6 each detected within 500 seeds (`results/mutants.csv`); full safety suite <= 15 min on cores 0-2; gofmt/vet/lint clean. Commits: `feat(raft): ...`, `feat(sim): ...`, `test: ...`.

### Step 2: KV service, exactly-once, Porcupine, snapshots (M3 + M4)
**Goal.** A linearizable replicated KV with compaction, checked on every simulated run.
**Work.** `rsm`, `kv`, `client` (event-driven + blocking), `linz`, workload and history recording in the sim, `raft.Compact` + `InstallSnapshot` + snapshot of the KV, mutants M7-M9, regression seeds file, `results/linearizability.csv`.
**Acceptance.** M3 and M4 checks: >= 1000 Porcupine-`Ok` histories (0 `Illegal`, `Unknown` reported) plus >= 500 with the 4 KiB snapshot threshold; `TestSnapshotCatchUp` >= 200 seeds; crash-during-compaction recovery tests; M7, M8, M9 detected within 500 seeds; retry-across-leader-change counter >= 20 % of histories; safety suites from step 1 still green. Commits per milestone.

### Step 3: Sharding and the production runtime (M5 + the production half of M6)
**Goal.** Sharded store with migration under test in the simulator, and real processes that can be started, killed and checked.
**Work.** `shardctrler`, `shardkv`, sharded clerk, multi-group sim topology, mutant M10; `internal/host`, `grpcnet` hardening, `Admin` service, `cmd/kvserver`, `cmd/kvctl`, `cmd/chaos`, `scripts/run_chaos.sh`, `scripts/run_local_cluster.sh`.
**Acceptance.** M5 checks (rebalance property test 10000 sequences; >= 300 sharded Porcupine-`Ok` histories; migration counter >= 1 in >= 90 % of runs; no double-serving checker; M10 detected) or the stated fallback; M6(a) real-process chaos: >= 30 runs (+ >= 10 sharded) all `Ok`; `go test -race` on host/transport packages clean where the race detector builds. Commits per milestone.

### Step 4: Benchmarks, optional extras, README (M6 benchmarks + M7 + M8)
**Goal.** Numbers for the CV bullet, plots, and the finished repo.
**Work.** `cmd/bench` (closed-loop and open-loop, exact percentiles, failover timer), `scripts/run_bench.sh`, E6/E7 runs with system info and load average, `scripts/make_plots.py`; optional E8 (ReadIndex), E9 (PreVote disruption), M7 Maelstrom (if easy); README (all items in M8), `DESIGN.md` final, PROGRESS.md final with the CV bullet filled only with measured values and reworded where unsupported, final full-suite run and `results/` summaries committed; confirm `docker ps --filter name=raft-kv` empty and no background jobs left.
**Acceptance.** `results/bench.csv`, `failover.csv`, `system.txt`, `throughput_latency.png`, `failover.png` exist and are produced by committed scripts; headline [X]/[Y] computed per section 8 with the conditions stated; every README number traceable to a results file with its command; README has the results table first, Mermaid diagram, key plot, method, one real failure story, "What didn't work" with numbers, reproduce steps, limits; `git status` clean; final commit `docs: finish README and results`.
