# PROGRESS

## Status
- [x] Spec written (`SPEC.md`), repo scaffold (`.gitignore`, `LICENSE`, `go.mod`/`go.sum`, `tools/`, `scripts/requirements.txt`).
- [x] Step 1: Raft core, storage, transports, simulator, safety tests (M1 + M2). Details below.
- [x] Step 2: KV service, exactly-once, Porcupine, snapshots (M3 + M4). Details below.
- [x] Step 3: Sharding and production runtime (M5 + M6 runtime/chaos). Details below.
- [ ] Step 4: Benchmarks, optional extras, README (M6 benchmarks + M7 + M8)

No background jobs, no containers running (checked at the end of step 1).

## Decisions
Full table with reasons in `SPEC.md` section 2 (D1-D15). Summary:
- Go 1.27 from the shared `swecy` env; module `github.com/dangnguyenducanh/raft-kv`.
- Raft core is a pure deterministic state machine (Tick/Step/Propose/Compact/Ready), no goroutines/time/sync, so one seed replays exactly; a virtual-time simulator and a real gRPC runtime drive the same server code.
- Transport behind an interface; protobuf + gRPC (grpc v1.85.1, protobuf v1.36.12, protoc 37.0, protoc-gen-go-grpc v1.6.2); generated code committed.
- Own WAL (CRC32C records) + atomic snapshot file; fsync policy `sync` (group commit) or `none` (benchmarks only).
- Reads through the Raft log; ReadIndex only as optional experiment; no leases, no PreVote/CheckQuorum, no membership change.
- KV ops Get/Put/Append/CAS with `(value, exists)` state so the Maelstrom lin-kv workload fits.
- Sharding: 16 shards, controller on its own Raft group, pull-based migration, per-shard session tables.
- No Docker: plain processes pinned with `taskset` (replicas on cores 0-1, load generator on core 2).
- Headline [X]/[Y] definition fixed before measuring: 5 replicas, fsync sync, write-heavy mix, open loop at 70 % of closed-loop peak.
- Maelstrom is optional; JDK 17 exists at `/usr/bin/java`; graphviz/gnuplot only in a separate env if needed.

Decisions taken in step 1 (deviations from or additions to `SPEC.md`):
- **simnet lives in `internal/sim`, not `internal/transport`** (D4): it needs the virtual clock and the seeded random streams, and `transport` must not depend on the simulator. `transport` holds the interface, `grpcnet` and `faulty`.
- **Sixth fault profile `figure8`** (scripted, always 5 nodes, one entry per AppendEntries). Why: with a no-op at election and batched replication, random faults almost never produce the interleaving of Figure 8, so mutant M3 (commit an earlier-term entry by counting replicas) survived 500 seeds x 5 random profiles (measured, see "What did not work"). The scripted profile detects it within 18 runs. Every seed therefore runs 6 profiles; the SPEC's "500 seeds x 5 profiles" is exceeded.
- **Random profiles also vary `MaxEntriesPerMsg`** (1, 2, 3, 5, 256 per run) and include a "ghost leader" nemesis (a node that just won an election is killed within 8 ms, usually before its no-op leaves the machine). They are cheap and widen the interleavings, but did not by themselves make M3 detectable.
- **Monotonicity across restarts.** SPEC 5.5 says `commitIndex` never decreases "across restarts too". `commitIndex` is volatile in Raft (a restarted node starts at its snapshot index and re-learns it), so I check monotonicity within one life, and across lives I check that every re-applied entry equals the ledger entry and that the recovered `currentTerm`/vote/acknowledged entries are not behind what the node had released (class `DurabilityOfAcks`).
- **Failure classes** map to the six required tests: ElectionSafety; LogMatching (+ LeaderAppendOnly); LeaderCompleteness; StateMachineSafety (+ Monotonicity); DurabilityOfAcks; Liveness. A panic inside the core or an exhausted event budget (1,000,000 events) is a failed run of its seed, not a dead test binary (`TestNoPanics`).
- **All safety tests share one sweep** (each run checks every property and reports the class of the first violation), so six tests cost one sweep of 3000 runs.
- **Snapshots are exercised in step 1 already**: the simulator's toy state machine (hash chain over applied entries) compacts every 8-40 applied entries (never for every fifth seed), so InstallSnapshot and recovery from snapshots run in every profile. M8 (InstallSnapshot always discards the log suffix) is already in `internal/raft` behind the mutant switch; its detection test belongs to step 2.
- `scripts/env.sh` sets `CC=gcc` because the conda default compiler name (`x86_64-conda-linux-gnu-cc`) is not installed; needed for cgo/race.

## What was built in step 1
| Milestone | Where | Check |
|-----------|-------|-------|
| M1 Raft core | `internal/raft` (Figure 2 comments, `DESIGN.md`) | 17 handler tests: vote rules (8 cases), AppendEntries truncate / no-truncate / hints / commit index, Figure 8 commit rule, leader counts itself only after Sync, hint-driven backtracking, pipelining and heartbeat repair, persistence across restart, compaction and InstallSnapshot (both suffix cases) |
| M1 storage | `internal/storage` (`Model`), `wal`, `simstore` | WAL: round trip, torn tail at every byte offset, bit flip at every byte, crash at every step of the snapshot write (both suffix cases), corrupt snapshot refuses start, 100k-op load keeps log below threshold + one batch, native fuzz 60 s; simstore: settled data survives, loss is a prefix of whole operations |
| M1 transports | `internal/transport` (`grpcnet`, `faulty`) | 3-node gRPC cluster with real WAL: leader after ~0.5 s, 1000 commands replicated, same applied sequence on all nodes |
| M2 simulator | `internal/sim` | see numbers below |
| lint | `scripts/lint_determinism.sh` | clean; verified that it fails on an injected `time` import |

## Measured results (step 1)
Machine: shared host, cores 0-2 only, load average 30-40 from other users during every run (24-core host), Go 1.27.5, `taskset -c 0-2 go test -p 3 -parallel 3`.

- **Full safety suite** (`scripts/run_tests_full.sh` with `RAFTKV_SEEDS=3000`, 3000 seeds x 6 profiles = **18,000 runs per test**, 3 nodes for odd seeds and 5 for even; the SPEC asks for 500 seeds x 5 profiles): ElectionSafety, LogMatching, LeaderCompleteness, StateMachineSafety, DurabilityOfAcks, Liveness, NoPanics: **0 violations each**. Wall time of the whole `go test ./...` including the sweep, determinism test and gRPC test: **541 s** (limit 15 min = 900 s), load average 43-46 at the end. Counters per test, profile and node count (commits, campaigns, drops, duplicates, crashes, power losses, partitions, pauses, compactions, snapshots sent and installed): `results/safety.csv` (66 rows). With the default 500 seeds (3000 runs per test) the suite took 124 s in an earlier run before the checker fix below.
- **Determinism**: 200 seeds run twice, identical trace hashes (and at least 190 distinct hashes among them). 11 s.
- **Mutants** (`results/mutants.csv`, `go test -tags mutants`): M1 detected after 4 runs (DurabilityOfAcks), M2 after 4 (DurabilityOfAcks), M3 after 18 (LeaderCompleteness, profile figure8, seed 3), M4 after 2 (StateMachineSafety, lossy), M5 after 10 (DurabilityOfAcks, crashes), M6 after 3 (LeaderCompleteness, partitions). All within the first 18 runs, budget 500 seeds. The unit tests of `internal/raft` also fail under M1, M2, M3, M4, M6.
- **WAL fuzz**: 60 s, 33,826 executions on one core (core 0), 0 failures, load average 32 at the end (`results/wal_fuzz.txt`, `scripts/run_fuzz.sh`).
- **gRPC cluster test**: leader elected 0.5 s after start (limit 3 s); 1000 commands, 3 fsync batches on the leader's WAL.
- gofmt, `go vet ./...` (also with `-tags mutants`), `scripts/lint_determinism.sh`, `go mod tidy` all clean.

## Problems found while building (honest list)
- **Checker bug, not a Raft bug** (found by the first 20 seeds of the `partitions` profile): after an InstallSnapshot that discards the log, my log-matching shadow copy kept using the base hash of an old entry with a different term, so it reported a `LogMatching` violation between two correct nodes. Fix: rebase the shadow from the global ledger when the snapshot's last entry is not in the shadow. No Raft code changed.
- **Liveness check ran too early**: it fired at the moment of the final heal when clients had already finished, before the cluster could converge. Now it waits 5 s after the later of "all clients finished" and "heal", and the workload is long enough (60-110 commands per client) that clients are still active at the heal.
- **First mutant sweep hung** because a livelocked mutant never reached the checker's end; added the 1M-event budget (a livelock is a reported failure) and 10-seed chunks in the mutant test.
- **Checker false positive found by the 3000-seed sweep** (seeds 1076 and 1363, profile `crashes`; the 500-seed runs never hit it): LeaderCompleteness reported a leader of term 15 without the entry committed in term 17. A node had won the election of an old term late (its vote responses sat in the queue while it was paused) after newer terms had already committed more entries. Leader completeness only constrains leaders of terms *greater* than the commit term, so the ledger now records the committing term and the check uses it. Raft code unchanged. Both seeds are kept in `testdata/regress_seeds.json` (replayed by `TestRegressionSeeds`).
- No real bug has been found in `internal/raft` by the simulator so far; the replay machinery (`RAFTKV_REPLAY=<profile>:<seed>`, failing runs written to `results/raw/failures/`) is exercised by the mutants and by the two regression seeds.

## What did not work (for the README)
- **M3 under random faults.** With 500 seeds x the 5 random profiles (2500 runs, same checkers) M3 survived (`RAFTKV_NO_FIGURE8=1 RAFTKV_MUTANT_ONLY=M3 go test -tags mutants`). An earlier configuration (without the batch-size variation and the ghost-leader nemesis) found it once, at seed 347 (1734th run), which is luck, not coverage. Reason: a new leader appends its no-op at once and sends it together with older entries, so followers acknowledge the old entry and the no-op together and the commit counts the no-op; Figure 8 needs the old entry acknowledged alone (batch size 1), a leader killed before its no-op leaves (ghost entry of a higher term) and a second kill right after the old entry is counted. The scripted `figure8` profile reproduces exactly that and finds M3 in 18 runs.

## Step 2: KV service, exactly-once, Porcupine, snapshots (M3 + M4)

### What was built
| Milestone | Where | Check |
|-----------|-------|-------|
| M3 KV state machine | `internal/kv` (Get/Put/Append/CAS, `(value, exists)`, sessions `{lastSeq, lastReply}`, deterministic snapshot with sorted keys and sessions) | unit tests: put/get/append, empty value exists, CAS cases, session dedup, malformed command ignored, snapshot round trip, corrupt snapshot rejected |
| M3 host | `internal/rsm` (pending table `index -> (term, reply)`, apply, `MaybeCompact`, `Check` after every event) | reply only after apply; reply `NOT_LEADER` when another term's entry holds the index or the leader was deposed; compaction when the log exceeds the threshold |
| M3 client | `internal/client` (event-driven clerk: same `(client_id, seq)` on every retry, follows hints, one outstanding request) | 4 tests |
| M3 checker | `internal/linz` (Porcupine model partitioned by key, JSON dump, HTML visualisation) | the model rejects stale reads, lost updates, double append, wrong CAS outcomes |
| M3 workload | `internal/sim/kvload.go` (5-8 closed-loop clients, Get/Put/Append/CAS, client links drop and duplicate in the lossy profiles, history recorded as call/return times) | `TestLinearizableKV` |
| M4 snapshots | `raft.Compact`/`InstallSnapshot` (step 1 core), snapshot in `kv`, `rsm.MaybeCompact`, 4 KiB threshold in the simulator | `TestSnapshotCatchUp`, `TestLinearizableKV` with 4 KiB |
| M4 catch-up | `internal/sim/catchup.go` (profile `catchup`: cut off a follower until the others compacted past it, reconnect) | follower's own counter + all stores and state hashes equal |
| mutants | M7 no dedup, M8 InstallSnapshot discards the suffix, M9 Get from the leader's local map | `results/mutants.csv` |

### Measured results (step 2)
Machine: shared host, cores 0-2 only, `taskset -c 0-2 go test -p 3 -parallel 3`, load average 28-46 (45.5 at the end of the sweep), Go 1.27.5. Command: `RAFTKV_SEEDS=3000 RAFTKV_KV_SEEDS=300 RAFTKV_CATCHUP_SEEDS=300 scripts/run_tests_full.sh` (log in `logs/full_suite.log`, not committed).

- **Linearizability** (`results/linearizability.csv`, 4200 rows): 300 seeds x 7 profiles (calm, lossy, partitions, crashes, chaos, figure8, catchup) x 2 snapshot settings (1 MiB = never compacts, 4 KiB); 3 nodes in 1800 runs, 5 nodes in 2400. **4200 histories, 4200 `Ok`, 0 `Illegal`, 0 `Unknown`** (SPEC: >= 1000 plus >= 500 with 4 KiB). History size 299-638 operations (median 459); checker time median 0.48 ms, 99th percentile 16.4 ms, max 27.1 ms.
- **Retry across a leader change**: 3000 of 4200 histories (71 %; SPEC: >= 20 %). Per profile the median run has 31-47 such retried operations in chaos, crashes, figure8, partitions; calm and lossy have no leader change by construction (0).
- **Compaction**: all 2100 runs at 4 KiB compacted at least once (35,493 compactions in total, median 4 per run); 0 at 1 MiB, as intended. InstallSnapshot messages installed in 4 KiB runs: see the `snapshots_installed` column (e.g. 397 in partitions, 378 in figure8).
- **`TestSnapshotCatchUp`**: 300 seeds (150 with 3 nodes, 150 with 5): the scenario happened in 300 of 300, the cut-off follower installed a snapshot in 300 of 300 (own counter), stores and state hashes equal in all, histories `Ok` (`results/snapshot_catchup.csv`). SPEC: >= 200.
- **Mutants** (`results/mutants.csv`, budget 500 seeds): M7 detected after 2 runs (lossy, seed 1, Porcupine `Illegal`), M9 after 10 runs (partitions, seed 2, Porcupine `Illegal`), M8 after 684 runs (seed 98, profile chaos, i.e. within the first 98 of 500 seeds; detected by the `SnapshotSuffix` invariant of the checker, not by Porcupine). M1-M6 unchanged from step 1 (all within 18 runs). M8 also fails the unit test `TestCompactAndInstallSnapshot` in `internal/raft` (`RAFTKV_MUTANT=M8 go test -tags mutants ./internal/raft`).
- **Safety suites of step 1 still green** with the step 2 code (workload, checker changes): 18,000 runs per test, 0 violations in all seven classes; whole `go test ./...` 373 s at load average 45 (limit 900 s). Mutant run 30 s. `TestKVDeterminism`: 60 KV runs twice, identical trace hashes and histories.
- **Crash during compaction/snapshot write** (M4 c): `simstore` `TestCrashDuringCompaction` (every crash point of the simulated store) and `wal` `TestCrashAtEveryStepOfSnapshotWrite` (kills at each step of the real snapshot write and WAL rewrite, both suffix cases). **Log size bound** (M4 e): `wal` `TestLogSizeStaysBelowThresholdPlusBatch`, 100k operations.
- gofmt, `go vet ./...` (also `-tags mutants`), `scripts/lint_determinism.sh` clean.

### Decisions (step 2)
- **Seven KV profiles** = the six of step 1 plus `catchup` (the scripted lagging-follower scenario). Every seed runs all seven, twice (1 MiB and 4 KiB). `go test ./...` uses 10 seeds, the full run 300 (`RAFTKV_KV_SEEDS`).
- **A history is checked only when all its operations returned.** The liveness check demands that; an operation that never returned would need the "may or may not have happened" modelling, and a run where clients are stuck is already a failure (Liveness), so no pending operations enter Porcupine.
- **Reads go through the log** (D8 unchanged): a Get is a command. M9 is the contrast.
- **`STALE` reply for `seq < lastSeq`**: the client has moved on, so the answer is never used; it is not cached because only the last reply per client is kept.
- **Snapshot encoding** starts with a simulator-only header `[applied index, state hash]` followed by the store, so the catch-up check can compare state hashes.
- **M8 is detected by an invariant, not end to end.** The case it needs (a follower that already holds entries beyond the snapshot receives an InstallSnapshot) happened in 12 of 2100 runs at 4 KiB, and Porcupine never noticed it in 500 seeds x 7 profiles. The checker's `SnapshotSuffix` check (Figure 13 rule 6) makes it visible at the first occurrence (seed 98). The case is kept as a regression seed (`testdata/regress_seeds.json`).
- Sequence of `results/` files written by one command (`scripts/run_tests_full.sh`): safety.csv, linearizability.csv, snapshot_catchup.csv, mutants.csv.

### Problems and what did not work (step 2)
- No Raft or KV bug has been found by Porcupine or the checkers in the final code (0 `Illegal` in 4200 histories). I cannot say more than that: the simulator is a model of the network and the disks, and M7/M9 show the checks bite.
- M8 end to end: see decision above. 500 seeds of Porcupine alone would not have caught it; this is worth a line in the README "What didn't work".
- The `retried_across_leader_change` counter is saturated in the fault profiles (nearly every run has it), so the 71 % mostly measures which profiles have leader changes, not how hard retries are exercised. I report it as the SPEC asks and say so.
- Not done in this step (belongs to later steps): production runtime and real-process Porcupine runs (`N_real`), sharding.

### Commands (step 2)
```
. scripts/env.sh
go test ./...                                                  # quick: 10 KV seeds, 25 safety seeds
RAFTKV_SEEDS=3000 RAFTKV_KV_SEEDS=300 RAFTKV_CATCHUP_SEEDS=300 scripts/run_tests_full.sh
RAFTKV_REPLAY_KV=chaos:98:4096 go test ./internal/sim -run TestReplayKV -v -count=1   # replay one KV run
go test -tags mutants ./internal/sim -run TestMutantsDetected -v
RAFTKV_MUTANT=M8 go test -tags mutants ./internal/raft          # unit test notices M8
```

## Step 3: sharding and the production runtime (M5 + the production half of M6)

### What was built
| Milestone | Where | Check |
|-----------|-------|-------|
| M5 controller | `internal/shardctrler` (Join/Leave/Move/Query, `Rebalance`, sessions, snapshot) | `TestRebalanceProperties`: **10,000** random Join/Leave/Move sequences, after every Join/Leave the assignment is balanced (max - min <= 1), moves the brute-force minimum number of shards, and two stores fed the same commands are byte-equal; dedup, query, snapshot tests |
| M5 sharded KV | `internal/shardkv` (`SM`: Invalid/Serving/Pulling/BePulling/GCing; `Server`: poll, fetch, delete, confirm), `internal/client/shardclerk.go` | `TestShardLifecycle` walks one shard through every state and checks that a retried Append is not executed twice at the new owner; mutant M10 fails it |
| M5 replica glue | `internal/replica` (Raft + rsm + service + transport in one type) | driven by the simulator and by the host |
| M5 simulator | `internal/sim/shardsim.go`: controller group + 3 replica groups x 3, one virtual clock, faults in any group, Join/Leave/Move under traffic, final read of every key | `TestShardedLinearizable`, `TestMigrationNoLoss`, `TestShardedDeterminism` |
| M6 runtime | `internal/host` (mailbox goroutine, batch + one fsync, `Client.Do`, `Admin`), `cmd/kvserver`, `cmd/kvctl`, blocking clerks, `grpcnet.NewWith` (extra services on the Raft port) | in-process gRPC tests: group survives leader restart from disk, shards migrate across 9 processes' worth of servers |
| M6 chaos | `cmd/chaos`, `scripts/run_chaos.sh`, `scripts/run_local_cluster.sh` | see numbers |

### Measured results (step 3)
Machine: shared 24-core host, cores 0-2 only, load average 30-40 from other users, Go 1.27.5.

- **Sharded simulator** (`results/sharded_linearizability.csv`, command `RAFTKV_SHARD_SEEDS=300 RAFTKV_WRITE_RESULTS=1 go test ./internal/sim -run 'TestShardedLinearizable|TestMigrationNoLoss'`, also part of `scripts/run_tests_full.sh`): 300 seeds x 5 profiles (calm, lossy, partitions, crashes, chaos) = **1500 histories, 1500 `Ok`, 0 `Illegal`, 0 `Unknown`** (SPEC: >= 300). Every history ends with a read of every key after all faults healed. Per run: 305-648 operations (median 467), 6-10 keys, 4-17 configurations (median 12), checker time median 0.44 ms and 99th percentile 9.2 ms. **1500 of 1500 runs (100 %) completed at least one migration** (SPEC: >= 90 %); 72,944 shard installs and 17,981 configurations in total. 1125 runs use the 4 KiB snapshot threshold and all of them compacted (so the shard state machine's snapshot and restore are exercised); the other 375 never compact.
- **`TestMigrationNoLoss`**: 1500 runs where every client Puts increasing values to its own key and, after the final heal, the key must hold exactly the last acknowledged value (checked by the run itself, not by Porcupine): 0 lost writes, 72,548 shard installs. The same machinery detects mutant M12 (a migrating shard arrives empty) at the first run.
- **Ownership checker** (a global ledger of the controller's configurations): a group executed a request for a shard only in a configuration that gives it the shard; no shard was served by two groups at one configuration number; controller replicas agreed; after the heal every shard was Serving in its owner and Invalid elsewhere; all replicas of a group had equal state machines. 0 violations in 3000 runs.
- **Mutants** (`results/mutants.csv`, budget 500 seeds): M10 (sessions not transferred) detected after 7 runs by Porcupine (seed 2, lossy); **M11** (added, a shard that moved away keeps serving) after 4 runs by the ownership checker; **M12** (added, a migrating shard arrives without data) after 1 run. M1-M9 still detected; M3 needed 36 runs this time (was 18: the Raft fix below changed the trace), M8 still 684 runs (seed 98).
- **Safety suites rerun after the Raft fix**: 18,000 runs per test, 0 violations in all seven classes; 4200 KV histories all `Ok` (retry across a leader change in 3000 = 71 %); 300 catch-up seeds, 300 of 300 installed a snapshot. `scripts/run_tests_full.sh` with `RAFTKV_SEEDS=3000 RAFTKV_KV_SEEDS=300 RAFTKV_CATCHUP_SEEDS=300 RAFTKV_SHARD_SEEDS=300`: safety suites 383 s wall (limit 900 s), load average 36 at the start and 31 at the end.
- **Race detector**: `go test -race ./internal/host ./internal/transport/...` clean (host 24 s).
- **Real processes**: **30 runs of a 5-replica group and 10 sharded runs, all `Ok`** (SPEC: >= 30 plus >= 10). Command `scripts/run_chaos.sh` (replicas pinned to cores 0-1, clients/nemesis/Porcupine on core 2, load average 27-39 during the runs, `logs/chaos.log` not committed), files `results/real_linearizability.csv` and `results/sharded_real_linearizability.csv`.
  - 5-replica group, real WAL with fsync, real gRPC, 64 KiB snapshot threshold, 6 clients on 8 keys (Get/Put/Append/CAS), nemesis = SIGKILL of a random replica, of the leader, or of the whole group (restart from disk), isolate the leader, split the group, cut one direction of a link, all through the `Admin` service for links: 60 s of faults per run (60.3-64.1 s including the final reads). 30 runs, 20,784 operations (median 729 per run, 362-960), **0 `Illegal`, 0 `Unknown`**; checker time median 0.8 ms, max 8.2 ms. 659 replica kills in total (median 19 per run; they include whole-group kills), 68 of them of a leader (28 of 30 runs killed a leader at least once), 188 link faults, every run had retried operations (median 74).
  - Sharded: controller (3) + 2 groups x 3 = 9 processes, a driver issuing Join/Leave/Move through the controller during the 60 s (19-26 configurations per run), same nemesis in all three groups. 10 runs, 7,484 operations (median 725), **10 `Ok`**, 124 replica kills, 70 link faults, shard installs per run 66-105 (a lower bound: the counter restarts with the process, and the monitor samples once a second).
  - Do the real runs bite? I ran the same pipeline against a build with mutant M9 (`go build -tags mutants`, `RAFTKV_MUTANT=M9`, Get answered from the leader's local map): run 6 of 6 (30 s each) produced an `Illegal` history (`logs/chaos_mut_m9.log`); the 5 earlier runs did not, so a single real run is a weaker detector than a simulated one.
  - Limits: a process kill is not a power loss (the OS keeps the page cache), so lost-unsynced-write bugs are only covered by the simulator; links are cut by the application (`faulty`), not by iptables; the history has no pending operations (every client retries until it succeeds, and a client that cannot finish within 90 s of the final heal fails the run).

### A real Raft bug found by the sharded simulator
Seed 264 of the `partitions` profile (own-key workload) hit the 1M-event budget at 9.5 s of virtual time with 63k and 130k messages queued at the leader and one follower of group 1, while the third replica of that group was partitioned and waiting for a snapshot (`testdata/regress_seeds.json`, `RAFTKV_REPLAY_SHARD=partitions:264:4096:own`). It never showed in the 3000-seed single-group sweeps. Bisect: `Raft.commitNotSent` counted a follower that needs an InstallSnapshot; its commit index is delivered by the snapshot path and never updates `sentCommit`, so `commitNotSent` stayed true and every `Ready` of the leader ran `broadcast` again. Making `commitNotSent` skip followers that wait for a snapshot cures the seed on its own; I also made `broadcast` send only when there is something to say (entries inside the window, an unsent commit index, or a snapshot due). What I could not do is build a leader-only unit test that reproduces the storm (the obvious one passes on the old code too), so the multi-group seed is the regression test. The exact chain from the stuck flag to 130k queued messages I have not traced message by message; the bisect is the evidence.

While chasing it I first suspected the unbounded window (16 messages in flight cap), implemented it and then removed it again: with the `commitNotSent` fix alone the seed passes and the cap only changed message counts (35k vs 80k messages in that run), so it was not the cause.

### Decisions (step 3)
- **Rebalance gives the "+1" targets to the groups that hold the most shards today** (ties by gid), not to the first groups by gid (SPEC 5.9 changed). With the SPEC rule a Join could move more shards than necessary; the property test computes the true minimum by brute force over all choices and the old rule fails it.
- **Polling uses `QUERY_LOCAL` (no log write)**, and the `ShardClerk` refreshes its configuration the same way and rotates through controller replicas. First version polled with a log `Query` every 50 ms per group: the idle controller grew by about 60 entries per second and its replicas never reached the same applied index at the end of a run (my final check noticed). A configuration never changes after creation, so any replica may answer. `Query` through the log stays for `kvctl query`.
- **`FetchShard` is answered by any replica**, not only the leader (SPEC 5.10 changed): a BePulling shard is frozen, so all replicas that applied the configuration hold the same bytes.
- **Sharded simulator is a separate harness** (`shardsim.go`) on the same virtual clock and random streams, driving `replica.Replica`; the step 1 simulator and its checkers are unchanged (apart from `kvClient` taking a `doer` interface). Raft-level invariants are not checked in the multi-group runs (the single-group sweeps cover the same raft package); instead each group's replicas must end with equal state machines and applied indexes, which is what a state machine safety violation would break.
- **Profiles of the sharded runs**: calm, lossy, partitions, crashes, chaos; chaos adds, over the single-group faults, power loss of a whole group, an isolated leader and two groups cut from each other.
- **Sessions are per shard** (each shard is a `kv.Store`), so they migrate with the shard. `kv.Store` got `Parts()`/`FromParts()` to ship data and sessions separately.
- **Results files**: `linearizability.csv` (single group, step 2), `sharded_linearizability.csv`, `real_linearizability.csv`, `sharded_real_linearizability.csv`. SPEC 8 describes one file with a `kind` column; I kept the step 2 file as is (a rewrite means rerunning 4200 histories for a column) and the `kind` column is in every file, so [N] is the sum of the `Ok` rows of the four files.
- **Real-process runs use a 64 KiB snapshot threshold** so compaction and InstallSnapshot happen during a 60 s run (production default stays 1 MiB).
- **Admin service on the same port** as the Raft stream and `Client.Do` (one port per replica); `--admin` is a bool that turns it on. Never enable it outside tests.
- **`kill -9` is SIGKILL of the whole process group** (taskset wrapper included); the replica restarts from its directory. Unsynced-write loss is only simulated (a process kill does not lose page-cache data).

### Problems and what did not work (step 3)
- The log-query polling design and the missing `commitNotSent` fix were the two real problems; both found by the new simulator, not by reading code.
- Own-key final check initially failed Porcupine ("Illegal") because the final reads were recorded in a history that contained no writes; own-key runs now skip Porcupine (a check bug, not a store bug).
- A debugging detour used 40 GB of RAM for about two minutes (a runaway replay with debug counters, killed by hand); nothing else was affected. The debug code was removed.
- Not done in this step: benchmarks, E8 ReadIndex, Maelstrom (step 4). Failover times belong to step 4.

### Commands (step 3)
```
. scripts/env.sh
RAFTKV_SHARD_SEEDS=300 RAFTKV_WRITE_RESULTS=1 go test ./internal/sim -run 'TestShardedLinearizable|TestMigrationNoLoss|TestShardedDeterminism' -v -count=1 -timeout 0
RAFTKV_REPLAY_SHARD=partitions:264:4096:own go test ./internal/sim -run TestReplayShard -v -count=1      # replay one sharded run
go test -tags mutants ./internal/sim -run TestMutantsDetected -v                                          # M1-M12
go test -race ./internal/host ./internal/transport/...
scripts/run_chaos.sh                       # 30 real runs + 10 sharded real runs, 60 s each (about 50 min)
scripts/run_local_cluster.sh sharded       # 9 real processes for hand testing; bin/kvctl --book data/local/book.txt --ctrl g100 ...
```

## Facts checked while writing the spec (2026-12-10)
- protoc 37.0 zip, Maelstrom v0.2.4 tarball, raft.pdf, Porcupine README all reachable (HTTP 200).
- `go mod tidy` and `go mod verify` clean with grpc v1.85.1, protobuf v1.36.12, porcupine v1.3.1.
- fsync of a small append on the root NVMe: ~6.7 ms average at load average ~40.
- matplotlib 3.11 and pandas 3.1 present in `swecy`; race detector prerequisites (cgo, gcc) present.

## Commands (step 1)
```
. scripts/env.sh                                   # PATH, CC=gcc, GOMAXPROCS=3
scripts/gen_proto.sh                               # only after editing proto/raftkv.proto
go test ./...                                      # quick: 25 seeds x 6 profiles
scripts/run_tests_full.sh                          # 500 seeds, writes results/safety.csv and results/mutants.csv
RAFTKV_SEEDS=3000 go test -timeout 0 ./internal/sim -run 'Safety|Matching|Completeness|Durability|Liveness|Panics'
go test -tags mutants ./internal/sim -run TestMutantsDetected -v
RAFTKV_REPLAY=chaos:123 go test ./internal/sim -run TestReplay -v   # replay one run, prints the trace tail on failure
scripts/run_fuzz.sh                                # 60 s WAL fuzz -> results/wal_fuzz.txt
scripts/lint_determinism.sh
```

## Measured results (overall)
Step 1 numbers are above. The CV bullet placeholders [N], [X], [Y] stay unfilled until `results/` has the numbers (SPEC section 8): [N] needs the Porcupine histories of step 2 onward, [X]/[Y] the benchmarks of step 4.
