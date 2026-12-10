# DESIGN

How the Raft core works, what it persists and when, and where I deviate from the paper. This is the final version: core, storage, transports, simulator, KV service, snapshots, sharding, production host, benchmark harness, Maelstrom adapter.

Sources: Ongaro and Ousterhout, "In Search of an Understandable Consensus Algorithm" (USENIX ATC 2014, extended version raft.pdf), Figure 2 (rules), Figure 13 (InstallSnapshot), sections 5.1-5.4, 7, 8. Every handler in `internal/raft/raft.go` carries a comment `Fig.2 <RPC> receiver impl. <n>` for each rule it implements.

## 1. The core is a state machine that is driven from outside

```
Tick()        one unit of logical time passed
Step(msg)     a message arrived
Propose(cmd)  the application wants cmd replicated (leader only)
Compact(i, s) the application has a snapshot s covering applied entries <= i
Ready()       what must now be sent and applied (after one Sync of buffered writes)
Advance(rd)   the application applied rd
```

No goroutines, no `time`, no `sync`, no global random generator (`scripts/lint_determinism.sh` enforces it for the protocol packages and for the simulator). Why: the same code has to run under a virtual clock (a seed replays bit for bit) and under real goroutines and gRPC. The host decides when time passes and when to call `Ready`.

Randomness (election timeout in `[30, 60)` ticks of 10 ms, drawn again on every timer reset) comes from a `*rand.Rand` that the host passes in.

## 2. State

Persistent (Figure 2): `currentTerm`, `votedFor`, `log[]`. Plus the snapshot `(lastIncludedIndex, lastIncludedTerm, data)`. Volatile: `commitIndex`, `lastApplied`; on a leader `nextIndex[]`, `matchIndex[]`.

The log slice holds the entries after `snapIndex`; `termAt(i)` answers `snapTerm` for `i == snapIndex`. Indices start at 1 (index 0 has term 0).

`commitIndex` is volatile on purpose: after a restart it is `snapIndex`, and the entries after it are committed again by the next leader's heartbeats and applied again. The application must therefore apply by index and be able to restore from the snapshot first (the first `Ready` after a restart carries the snapshot). The simulator's state machine does exactly that.

## 3. Persist before respond, group commit

Raft never writes to disk by itself in a handler. `SetHardState`, `Append` and `SaveSnapshot` on the `Storage` interface only *buffer*. `Ready()` calls `Storage.Sync()` once if anything is dirty, and only afterwards returns the outgoing messages and the committed entries. So

* a vote, an `AppendEntries` acknowledgement and a campaign's `RequestVote` all leave the process only after the data they depend on is durable (Figure 2: "updated on stable storage before responding to RPCs");
* the leader counts itself towards a majority only up to its *durable* last index, so a leader that has not synced an entry yet cannot commit it by counting its own copy;
* many proposals handled between two `Ready` calls share one fsync (group commit). In the gRPC test 1000 proposals needed 3 fsync batches on the leader.

A failed `Sync` panics: after a failed fsync I no longer know what is on disk, and the only safe reaction is fail-stop.

## 4. What I implemented from Figure 2, and the points that are easy to get wrong

* **All servers.** A message with a higher term sets `currentTerm`, clears `votedFor`, makes the node a follower (and persists). A lower-term request gets a rejection carrying the current term, a lower-term response is ignored.
* **Election timer.** It counts ticks since the last valid `AppendEntries` from the current leader or the last vote granted. A follower that merely sees a higher term in a vote request does not reset it; a candidate or leader that steps down does.
* **RequestVote.** Grant if `votedFor` is empty or the candidate, and the candidate's log is at least as up to date (last term first, then length, section 5.4.1).
* **AppendEntries receiver.** Reject without a matching `(prevLogIndex, prevLogTerm)` and return a hint (`conflict_term` and the first index of that term, or `conflict_index = lastIndex+1` if the log is too short). Truncate **only on a real conflict**: a delayed or duplicated message whose entries already match must not erase newer entries (unit test `TestAppendTruncatesOnlyOnConflict`, mutant M4). `commitIndex = min(leaderCommit, prevLogIndex + len(entries))`, i.e. the index of the last *new* entry, not `lastIndex`. Entries at or below the follower's snapshot are skipped because they are committed and therefore identical everywhere.
* **Leader.** A no-op entry of the new term is appended at election (section 8, Figure 8). `nextIndex` is advanced optimistically after a send (pipelining); a rejection moves it back using the hint, never below `matchIndex+1`. A follower that has not answered since the last heartbeat is restarted from `matchIndex+1`, so lost messages are repaired; all handlers are idempotent so duplicates are harmless. At most 1024 entries are in flight per follower, 256 entries or 1 MiB per message.
* **Commit rule.** The largest `N` with a majority `matchIndex >= N` **and** `log[N].term == currentTerm`; entries of earlier terms commit only indirectly (Figure 8; unit test `TestFigure8NoCommitOfOldTermByCounting`, mutant M3).

## 5. Snapshots (section 7, Figure 13)

* `Compact(i, data)` requires `i <= applied`, persists the snapshot and drops the log through `i`.
* When a follower needs entries that were compacted away (`nextIndex <= snapIndex`) the leader sends `InstallSnapshot`, resending at most once per two heartbeat periods.
* **Deviation from Figure 13:** the snapshot travels in one message (no `offset`/`done` chunking). gRPC's message limit is raised to 64 MiB; a larger state machine would need chunking.
* The receiver acknowledges but ignores a snapshot that does not go beyond its `commitIndex`. Otherwise it keeps the log suffix after the snapshot if it has an entry with the snapshot's last index and term (rule 6), else it discards the whole log (rule 7), persists both atomically, and surfaces the snapshot in the next `Ready`.

## 6. Storage

`storage.Storage` is the interface. `storage.Model` is the in-memory image with the semantics of "truncate after prev, then append" and "snapshot with/without suffix" written once; both implementations use it.

**`wal`** (disk). Records `[len u32][crc32c u32][type u8][payload]` for hard state, entries (with `prev`, truncate-then-append) and snapshot markers. Recovery replays until the first short read or bad CRC and cuts the file there (a torn tail), so a recovered log is always a prefix of what was written. A snapshot is written to `snapshot.tmp`, fsynced, renamed, directory fsynced; then the WAL is rewritten from the in-memory image the same way. A crash between the two renames leaves a new snapshot next to an old WAL; `reconcile` keeps the old suffix only if it contains the snapshot's last entry with the same term. A corrupt snapshot file stops startup instead of being ignored (it is replaced atomically, so corruption is not a torn write). `--fsync=none` is the benchmark-only option that skips every fsync.

**`simstore`** (simulator). Same semantics, but it knows which operations are *pending* (buffered), *in flight* (after `Sync`, before the fsync "finished" in virtual time) and *durable*. A crash keeps the durable image plus, half of the time, a random prefix of the in-flight and pending operations. That is what makes "released a message before the fsync finished" (mutant M5) visible.

## 7. The simulator

One seed determines everything. The pieces:

* virtual clock and an event heap ordered by `(time, sequence)`; independent random streams per purpose (network, faults, workload, each node), so adding a draw in one place does not shift the others;
* network: every message is marshalled and unmarshalled, delayed by an independent random latency (so messages reorder), dropped, duplicated; partitions (random bipartition, isolate the leader, one-way cut) cut both at send and at delivery;
* nodes: an fsync takes virtual time and the node processes no input meanwhile (as the production host loop does); crash with torn/lost unsynced data, restart from what survived, whole-cluster power loss, pauses, clock skew of +-10 %;
* client workload: 5-8 closed-loop clients propose opaque commands, retry on timeout and follow leader hints; a command is complete when some node applies it;
* five fault profiles (`calm`, `lossy`, `partitions`, `crashes`, `chaos`), every seed under every profile, 3 nodes for odd seeds and 5 for even seeds;
* a toy state machine (hash chain over applied entries) with snapshots every 8-40 applied entries (never for every fifth seed), so compaction and InstallSnapshot are exercised in every profile.

Properties checked after every event (`internal/sim/checker.go`): election safety, leader append-only, log matching (hash of the log prefix per `(index, term)`), leader completeness (against a global ledger of committed entries), state machine safety (the applied entry and the state-machine hash at every index agree on all nodes), monotonicity, durability of acknowledgements and votes across crashes, and liveness (a write commits within 10 s of the final heal, all clients finish within 60 s, all nodes converge). The first violated property stops the run and is reported with its class.

`Monotonicity` and the SPEC's "commitIndex never decreases, across restarts too": `commitIndex` is volatile in Raft, so across a restart it legitimately restarts at the snapshot index. I check within one life, and I check the ledger of committed entries across lives (a restarted node re-applies entries and each must equal the ledger entry).

## 8. Mutants

A build with `-tags mutants` reads `RAFTKV_MUTANT` and breaks one rule on purpose (`internal/raft`): M1 votedFor not persisted, M2 currentTerm not persisted, M3 commit of earlier-term entries by counting replicas, M4 truncate on every AppendEntries, M5 messages released before the fsync finishes, M6 vote without the up-to-date check. M7 (the KV state machine does not deduplicate), M8 (InstallSnapshot always discards the log suffix) and M9 (a Get is answered from the leader's local map without the log) belong to the KV layer. `results/mutants.csv` lists which test noticed each one and after how many runs.

## 9. The KV service on top (steps 1 and 2)

```
Clerk (client)  --Request{client_id, seq, op}-->  kv.Server.HandleClient
                                                       |  Submit(marshalled request)
                                                  rsm.Server  --Propose-->  raft.Raft
                                                       |  after the entry commits and is applied
                                                  kv.Store.Apply  --reply-->  Clerk
```

* **A reply means "committed".** `rsm.Submit` calls `Propose`, remembers `index -> (term, reply)` and answers only when `ApplyEntry` reaches that index. The reply is given a result only if the entry that committed at the index has the term the request was proposed in: a log has at most one entry per `(index, term)` (section 5.3), so a different term means a different command won that slot. A leader that is deposed (`Check` after every event) or a request overwritten by a newer leader gets `NOT_LEADER` with a hint, and the client retries.
* **Exactly-once** (section 8 of the paper). Each client has an id and a sequence number, one outstanding request at a time. `kv.Store` keeps `sessions[client] = {lastSeq, lastReply}` and the table is part of the snapshot. `seq == lastSeq` returns the cached reply, `seq < lastSeq` is `STALE` (the client moved on), `seq > lastSeq` executes. All attempts of one request use the same `(client_id, seq)`, so a request that is proposed twice (a retry after a timeout, a duplicated network message, a retry after a leader change) is applied once. Mutant M7 removes the check and Porcupine rejects the history. Limit: the table never shrinks.
* **Reads go through the log** (D8). A Get is a log entry like any other, so it is ordered with the writes and needs no lease or ReadIndex. Mutant M9 answers a Get at once from the leader's map; a leader that was cut off and does not know it yet returns stale data and Porcupine rejects the history.
* **Client**: `client.Clerk` is a small state machine driven by `Env.Send` and `Env.After`. Timeout (1 s, virtual) goes to another replica, `NOT_LEADER` goes to the hinted leader after 30 ms (or to the next replica without a hint). It never reads a clock.
* **Snapshots** (section 7): `rsm.MaybeCompact` runs after `Advance`; when the retained log exceeds the threshold (4 KiB in the simulator, 1 MiB in production) it takes `StateMachine.Snapshot()` and calls `raft.Compact(applied, snapshot)`. The snapshot is `[applied index, state hash]` (a simulator-only header) followed by the store: keys sorted, then sessions sorted by client id, so equal states give equal bytes. A follower that has fallen behind the leader's snapshot gets `InstallSnapshot`, restores the store from it and continues with the entries after it.
* **How a history is checked.** Each client records `(call time, return time, input, output)` of every operation; a retry is part of the one operation. After the run `linz.Check` asks Porcupine whether the history is linearizable with respect to the sequential KV specification (per key, in parallel with all other keys, see `linz/model.go`). A history is only checked when all operations completed, which the liveness check demands (an operation that never returned would have to be modelled as "may or may not have happened").
* **Catch-up scenario** (`internal/sim/catchup.go`): one follower is cut off until every other node has compacted past its last index, then reconnected. The final check requires that it installed at least one snapshot (its own counter) and that all key-value stores and state hashes are equal.
* **Fig. 13 rule 6 as an invariant.** `checker.checkLog` verifies for each single InstallSnapshot that a follower which already had the snapshot's last entry keeps the entries after it. This case is rare (see `results/linearizability.csv`, column `snapshot_suffix_kept`), and the end-to-end checks did not notice mutant M8 in 500 seeds x 7 profiles, so the invariant is what makes M8 visible.

## 10. Sharding (step 3)

```
Clerk (ShardClerk) --Request--> any replica of the group that owns shard(key)
                                  shardkv.Server -> rsm -> raft, state machine shardkv.SM
shardkv.Server (leader only, every 50 ms):
   QUERY_LOCAL(cur+1) --> controller replica      (no log write: configurations are immutable)
   FetchShard         --> old owner, any replica  (data of a BePulling shard is frozen)
   DeleteShard        --> old owner leader        (goes through the old owner's log)
```

* **Controller** (`internal/shardctrler`): a state machine on its own Raft group holding `configs[0..n]`. `Join`, `Leave`, `Move` create `n+1`; `Query` through the log is linearizable; `QUERY_LOCAL` reads the replica's own copy (used by polling and routing, where a stale answer only costs a retry). `Rebalance` is deterministic, balanced (max - min <= 1) and moves the minimum number of shards. A property test checks all three on 10,000 random Join/Leave/Move sequences, with the minimum computed by brute force over every choice of which groups get the extra shard. Join/Leave/Move use the same `(client_id, seq)` dedup as the KV, so a retried Join does not create two configurations.
* **Shard states** (`internal/shardkv/sm.go`): `Invalid`, `Serving`, `Pulling`, `BePulling`, `GCing`. Only a log entry changes them: `Reconfig(cfg)`, `InstallShard`, `DeleteShard`, `ConfirmGC`. `Reconfig` is applied only for number `cur+1` and only when every shard is `Serving` or `Invalid`, so a chain of moves never skips a step and two migrations never overlap.
* **Per-shard sessions.** Every shard is a `kv.Store`: its keys and the `(client_id, seq)` table of the requests executed *for that shard* move together. A request that was executed at the old owner and retried at the new one is answered from the migrated session instead of running again (unit test `TestShardLifecycle`, mutant M10).
* **WRONG_GROUP and NOT_READY are not recorded in any session**, because the request did not run; the client may retry the same `(client_id, seq)` anywhere.
* **Why `FetchShard` can be answered by any replica.** A `BePulling` shard accepts no request, so from the moment the group applied the configuration its data and sessions are fixed; every replica that has applied it holds the same bytes. The leader-only rule of the SPEC is not needed for safety, so any replica answers and the new owner just asks the next server.
* **Why polling does not write to the log.** The first version polled with a log `Query` every 50 ms from each group's leader; the idle controller then grew 60 entries per second and replicas never settled to the same applied index. A configuration, once committed, never changes, so any replica may answer from its own copy; a lagging replica answers with an older number, which the poller ignores.
* **Limit.** A configuration that leaves a shard unassigned (gid 0) drops its data. The tests never remove the last group.

The multi-group simulator (`internal/sim/shardsim.go`) runs a controller group and three replica groups, 3 replicas each, on one virtual clock with faults in any group (crash, power loss, split inside a group, isolated leader, two groups cut from each other, message loss) while a driver issues Join/Leave/Move and 5-8 clients run. It checks: a group executes a request only for a shard that the controller's configuration (a global ledger) gives to it, and no shard is served by two groups at one configuration number; controller replicas agree; after the final heal every group reaches the last configuration, each shard is `Serving` in exactly its owner and `Invalid` elsewhere, and the replicas of a group have equal state machines; every client finishes; the history, which ends with a read of every key after all faults have healed, is linearizable (Porcupine); and, in the own-key workload, every key holds exactly the last value acknowledged to its client.

## 11. The production host (step 3)

`replica.Replica` is one replica of one group (Raft, rsm, one of three services, transport). `internal/host` runs one per OS process: one goroutine owns the replica; the ticker (10 ms), peer messages (gRPC streams, `grpcnet`), client requests (unary `Client.Do`) and admin calls all enter through a mailbox channel. The loop takes one event, drains up to 512 more, then runs `Ready`/`Release` until nothing is left: one fsync covers the whole batch. A failed fsync or a state machine that cannot apply a committed entry stops the process (fail-stop).

`--admin` serves the `Admin` service (block a link in one or both directions, add delay, heal, status) through the `faulty` transport wrapper: real-process tests cut links without root. `kill -9` is a process crash, not a power loss; losing unsynced writes is only simulated.

## 12. What I did not build, and what it costs (experiment E9)

There is **no PreVote and no CheckQuorum**, and membership is fixed. The consequence is the textbook one. A follower that is cut off keeps timing out, and every timeout raises its term. When the link comes back its first message carries that high term, and the "all servers" rule of Figure 2 forces the healthy leader to step down, although nothing was wrong with it. `internal/sim/disrupt.go` measures it: one follower is cut off for 10 s, then reconnected, and 5 s later I compare the leader and its term with those before the cut. Over 200 seeds (`results/prevote_disruption.csv`) the isolated node climbed a median of 22 terms, the term of the cluster was raised in every run, and a different node was leading in 111 of 200. With PreVote the isolated node could not have won a pre-election and would not have raised its term. The runs stay safe (all checkers pass); the price is availability: one election's worth of unavailable time per rejoin.

## 13. Benchmark harness (`cmd/bench`)

Everything is measured on real processes: `kvserver` replicas pinned to two cores, the load generator pinned to a third, real WAL, real gRPC over localhost. Reads go through the Raft log (D8), so a Get costs a log entry and an fsync like a Put; the read-heavy mix is therefore not faster than the write-heavy one by design, and the "read-heavy" results say so.

* **Closed loop**: N client goroutines, each with its own clerk (client id), each sends its next request when the last one returned. Warm-up 5 s, measured 30 s, latencies of all operations that completed in the window are kept and sorted (exact percentiles, nearest rank).
* **Open loop**: operation `i` is due at `t0 + i / rate` whatever happened to the earlier ones and its latency is measured from that due time, so a stall delays and lengthens later operations instead of hiding them (coordinated omission). 2048 client goroutines issue the arrivals, so the client does not queue unless the arrival rate times the latency exceeds that.
* **Failover**: a prober sends one Put at a time (same client id and sequence number until it succeeds, 200 ms per attempt, next replica after `NOT_LEADER` or a timeout). `kill -9` goes to the process group of the leader. The failover time is the completion time of the first success whose request was *sent after* the kill, minus the kill time: a request sent before the kill can only have been acknowledged by the old leader. Half the kills run with 16 closed-loop writers in the background.
* **What it cannot show**: `kill -9` leaves the page cache intact, so it measures process failover, not recovery from power loss. Latency is dominated by the fsync of the shared disk (see `results/fsync_probe.txt`), which varies by an order of magnitude with what other users of the host do.

## 14. Maelstrom adapter (`cmd/maelstrom-node`)

Maelstrom drives nodes over JSON on stdin/stdout. The adapter runs the same `replica.Replica` as the production host; Raft envelopes travel as base64 protobuf inside messages of type `raft`. Maelstrom clients pick a random node, so a follower forwards the request to the leader it knows (`fwd`) and relays the answer (`fwd_resp`). Error codes matter to the checker: a request that was never proposed fails with the definite code 11; after a proposal a lost leadership is the indefinite code 13 (the entry may still commit under the next leader), because answering "failed" for an operation that later takes effect would be a false claim. Only the `partition` nemesis exists in Maelstrom 0.2.4.
