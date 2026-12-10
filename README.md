# raft-kv

A sharded, linearizable key-value store on a Raft implementation I wrote from the paper in Go, with a deterministic fault-injecting simulator and Porcupine checks to find out whether it is correct.

## 1. Project Introduction

A sharded, linearizable key-value store on a Raft implementation I wrote from the paper (Go), together with the test machinery I used to find out whether it is correct: a deterministic fault-injecting simulator, invariant checkers that watch the Raft safety properties on every event, Porcupine on every client history, deliberately broken variants ("mutants") to show the tests notice real bugs, and real-process chaos runs with `kill -9` and cut links.

I built it to find out, with evidence, whether a Raft implementation I wrote from the paper is correct, and to see what that costs in throughput and latency. The problem is that a consensus implementation that passes a few happy-path tests says little about the interleavings of crashes, partitions and lost writes that break real ones, so most of the work is in the test machinery and in planting bugs to check that it notices them.

Headline result: across **5,740** Porcupine-checked client histories (5,700 simulated, 40 in real processes with `kill -9` and cut links) I found no linearizability violation, and the test suite catches 12 of 12 planted bugs. On a 5-process localhost cluster with fsync the headline latency was not stable (see Performance in section 2), so I report it with its spread rather than as one figure.

## 2. Project Overview, Features and Results

### Features

- Raft from Figure 2 of the paper (leader election, log replication, log compaction, InstallSnapshot), as a deterministic state machine with no goroutines, clock or global random generator.
- A replicated key-value service with exactly-once client sessions, and a sharded layer: a controller group, shard groups, and pull-based shard migration.
- A deterministic fault-injecting simulator (one seed determines everything) with invariant checkers that watch the Raft safety properties on every event.
- Porcupine linearizability checks on every client history, in the simulator and in real processes.
- Deliberately broken variants ("mutants") to show the tests notice real bugs.
- Real-process chaos runs with `kill -9` and cut links, a benchmark and failover load generator, and an adapter for Maelstrom's lin-kv workload.

### Architecture

```mermaid
flowchart TB
  C["Clerk / ShardClerk<br/>(client id, seq; retries with the same id)"] -->|"Request"| H
  subgraph H["replica process (cmd/kvserver) or simulated node"]
    direction TB
    SVC["service: kv / shardctrler / shardkv<br/>state machine + session table"]
    RSM["rsm: pending-request table, applier,<br/>snapshot trigger"]
    RAFT["raft core: Tick / Step / Propose / Compact / Ready<br/>pure state machine, no goroutines, no clock"]
    ST["storage: WAL + snapshot file (disk)<br/>or simstore (simulator)"]
    TR["transport: grpcnet (production)<br/>simnet (simulator), faulty wrapper"]
    SVC --> RSM --> RAFT
    RAFT -->|"buffered writes, one Sync per batch"| ST
    RAFT -->|"messages released after Sync"| TR
  end
  TR <-->|"Raft envelopes, shard fetch / delete"| P["other replicas and groups"]
  CTRL["controller group (own Raft group):<br/>configurations, Join / Leave / Move / Query"] -.->|"poll, QUERY_LOCAL"| SVC
  SIM["internal/sim: virtual clock, seeded faults,<br/>invariant checkers, Porcupine"] -.->|"drives the same code"| H
  HOST["internal/host: mailbox goroutine, real ticker, gRPC,<br/>Admin service for cut links"] -.->|"drives the same code"| H
```

The Raft core is a state machine that something else drives: `Tick`, `Step`, `Propose`, `Compact`, `Ready`, `Advance`. It has no goroutines, no `time`, no `sync`, no global random generator (`scripts/lint_determinism.sh` enforces that), so the simulator runs the exact production code on a virtual clock and a seed replays bit for bit. `DESIGN.md` explains each piece, the persistence points and every place where I deviate from the paper.

### Method

**Raft.** Figure 2 of the paper, rule by rule: every handler carries a comment `Fig.2 <RPC> receiver impl. <n>` for the rule it implements. The easy-to-get-wrong points are in `DESIGN.md`: truncate only on a real conflict (a duplicated message must not erase newer entries), `commitIndex = min(leaderCommit, index of the last new entry)`, a no-op at election, commit by counting only entries of the current term (Figure 8), the log-up-to-date comparison in votes. Persistent state is buffered by the handlers and made durable by one `Sync` in `Ready()`, before any message that depends on it is released; many proposals share one fsync. InstallSnapshot is one message (a deviation from Figure 13 that I list as a limit).

**Storage.** An own write-ahead log with CRC-32C framed records, torn-tail recovery and an atomically replaced snapshot file; a fuzz test feeds it arbitrary and bit-flipped bytes. The simulator's store knows which writes were pending, in flight or durable, so a simulated crash loses unsynced data and can tear the last record.

**Simulator.** One seed determines everything: network latency, loss, duplication, partitions, crashes, power loss, pauses, clock skew and the client workload, with independent random streams per purpose so that adding a draw in one place does not shift the others. Six fault profiles (`calm`, `lossy`, `partitions`, `crashes`, `chaos` and a scripted `figure8`), 3 or 5 nodes by seed parity. Checkers run after every event: election safety, leader append-only, log matching, leader completeness against a ledger of committed entries, state machine safety, monotonicity, durability of acknowledged writes and votes across crashes, liveness. A failing seed writes a reproduce command; every past failure is in `testdata/regress_seeds.json` and replayed by every test run.

**Linearizability.** Clients record (call time, return time, input, output) of every operation, a retry being part of one operation. Porcupine checks the history against a sequential KV specification (Get, Put, Append, CAS with a "key exists" bit), partitioned by key. Reads go through the Raft log, so a Get is ordered with the writes and needs no lease; mutant M9 shows what a shortcut would look like.

**Exactly-once.** Each client has an id and a sequence number; the replicated state machine keeps `(last seq, last reply)` per client, inside the snapshot. A retry after a timeout, a duplicated message or a leader change is applied once. Mutant M7 removes the check and Porcupine rejects the history within 2 runs.

**Sharding.** 16 shards, `fnv32a(key) % 16`. The configuration lives in a state machine on its own Raft group; `Rebalance` is deterministic, balanced and moves the minimum number of shards (checked against a brute force on 10,000 random sequences). A group changes configuration one number at a time and migrates shards by pull: `Pulling`, `BePulling`, `GCing`, each transition a log entry. The session table is per shard and travels with it, so a request that ran at the old owner and is retried at the new one is not executed twice (mutant M10).

**Real processes.** `internal/host` wraps the same `replica.Replica` in a mailbox goroutine with a real ticker and gRPC. `cmd/chaos` starts replicas, kills them with SIGKILL, cuts links through an Admin service, runs clients and checks the history with Porcupine. `cmd/bench` is the load generator (closed loop, open loop, failover timer). `cmd/maelstrom-node` is an adapter that lets Maelstrom's lin-kv workload run against the same replica.

### Results

Everything below was measured on one shared host (24 cores, load average 27 to 102 from other users during the runs) with my processes pinned to three cores. Every number is computed from a file under `results/` by `scripts/render_readme.py` (this README is generated from `docs/README.tmpl.md`; `results/summary.txt` lists every value), and the command that writes each file is named next to the number.

#### Correctness

| suite | environment | nodes | runs | faults | result | notes |
|---|---|---|---|---|---|---|
| Raft safety: election safety, log matching, leader completeness, state machine safety, durability of acks, liveness, no panics | simulator | 3 and 5 | 18,000 per property (3,000 seeds x 6 profiles) | drops, duplicates, reordering, latency spikes, partitions, crashes with lost and torn writes, power loss, pauses, clock skew, a scripted Figure 8 | **0 violations** in all 7 classes | 180,848 crashes, 68,483 power losses, 119,309 partitions, 72,853 snapshots installed in total |
| KV linearizability (Porcupine) | simulator | 3 and 5 | 4,200 histories | the same, plus a scripted lagging-follower profile; half of the runs compact the log every 4 KiB | **4,200 Ok, 0 Illegal, 0 Unknown** | median 459 operations per history; 3,000 histories contain a client retry that crossed a leader change; 35,520 log compactions in the 4 KiB runs |
| Snapshot catch-up | simulator | 3 and 5 | 300 seeds | a follower is cut off until the others have compacted past it | **300 of 300** installed a snapshot and ended with the same state as the leader | |
| Sharded KV linearizability (Porcupine) | simulator, controller + 3 groups x 3 | 12 | 1,500 histories | Join/Leave/Move under traffic, crashes, partitions, power loss | **1,500 Ok, 0 Illegal, 0 Unknown** | 1,500 runs migrated at least one shard; 72,944 shard installs in total |
| Migration loses nothing | simulator, same topology | 12 | 1,500 runs | every client writes its own key while shards move | **0 lost writes** | no shard was served by two groups at one configuration number; replicas of a group ended equal |
| KV linearizability (Porcupine) | **real processes**, real WAL with fsync, real gRPC | 5 | 30 runs of 60 s | `kill -9` of random replicas, of the leader, of the whole group; leader isolated, group split, one-way link cuts | **30 Ok, 0 Illegal, 0 Unknown** | 20,784 operations, 659 kills (68 of a leader), 188 link faults |
| Sharded KV linearizability (Porcupine) | **real processes** | 9 | 10 runs of 60 s | the same in all three groups, Join/Leave/Move during traffic | **10 Ok** | 7,484 operations, 124 kills |
| lin-kv workload, checked by **Maelstrom** (Jepsen's checker, not my model) | real processes over Maelstrom's network | 3 | 12 runs of 60 s | network partitions every 5 s | **12 of 12 valid** | 12,625 operations succeeded, 16,933 failed with a definite error and 716 ended indefinite (definite failures include reads of missing keys, compare-and-set mismatches and requests refused with "no leader known"; I did not split the 16,933 by cause); only the `partition` nemesis exists in Maelstrom 0.2.4 |
| Rebalance property test | unit test | - | 10,000 random Join/Leave/Move sequences (a constant in `TestRebalanceProperties`) | - | balanced, minimal movement (brute-force minimum), deterministic in all | |
| WAL fuzzing | go fuzz, one core | - | 60 s, 33,826 executions | arbitrary and bit-flipped logs | 0 failures | recovery always returns a prefix of what was written |

Sum of Porcupine-checked histories that came back `Ok`: **5,740** (5,700 simulated, 40 in real processes), no `Illegal`, no `Unknown`. The Maelstrom runs are separate.
Machine: shared 24-core host, work pinned to cores 0-2, go1.27.5 linux/amd64. Commands: `RAFTKV_SEEDS=3000 RAFTKV_KV_SEEDS=300 RAFTKV_CATCHUP_SEEDS=300 RAFTKV_SHARD_SEEDS=300 scripts/run_tests_full.sh` (writes `results/safety.csv`, `linearizability.csv`, `snapshot_catchup.csv`, `sharded_linearizability.csv`, `migration_noloss.csv`, `prevote_disruption.csv`, `mutants.csv`), `scripts/run_chaos.sh` (`real_linearizability.csv`, `sharded_real_linearizability.csv`), `scripts/run_maelstrom.sh` (`maelstrom.csv`), `scripts/run_fuzz.sh` (`wal_fuzz.txt`). Date: 2026-12-10.

#### Would the tests notice a real bug? Mutants

Each mutant is a build (`-tags mutants`) that breaks one rule on purpose. The test suite has to fail on it within 500 seeds. M11 and M12 are mutants I added for the sharding layer.

| mutant | bug | detected by | runs until detection |
|---|---|---|---|
| M1 | votedFor not persisted | DurabilityOfAcks (`TestDurabilityOfAcks`) | 4 (first at seed 1, profile crashes) |
| M2 | currentTerm not persisted | DurabilityOfAcks (`TestDurabilityOfAcks`) | 4 (first at seed 1, profile crashes) |
| M3 | leader commits an earlier-term entry by counting replicas (Figure 8) | LeaderCompleteness (`TestLeaderCompleteness`) | 36 (first at seed 6, profile figure8) |
| M4 | follower truncates its log on every AppendEntries, match or not | StateMachineSafety (`TestStateMachineSafety`) | 2 (first at seed 1, profile lossy) |
| M5 | responses released before the fsync completes | DurabilityOfAcks (`TestDurabilityOfAcks`) | 10 (first at seed 2, profile crashes) |
| M6 | vote granted without the up-to-date check | LeaderCompleteness (`TestLeaderCompleteness`) | 3 (first at seed 1, profile partitions) |
| M7 | no (client_id, seq) deduplication in the state machine | NotLinearizable (`TestLinearizableKV`) | 2 (first at seed 1, profile lossy) |
| M8 | InstallSnapshot always discards the log suffix | SnapshotSuffix (`TestLogMatching`) | 684 (first at seed 98, profile chaos) |
| M9 | Get served from the leader's local map without the log | NotLinearizable (`TestLinearizableKV`) | 10 (first at seed 2, profile partitions) |
| M10 | client sessions are not transferred with a migrating shard | NotLinearizable (`TestShardedLinearizable`) | 7 (first at seed 2, profile lossy) |
| M11 | a shard that moved away keeps serving requests (BePulling is not frozen) | ShardOwnership (`TestShardedLinearizable`) | 4 (first at seed 1, profile crashes) |
| M12 | a migrating shard is installed without its data | NotLinearizable (`TestShardedLinearizable`) | 1 (first at seed 1, profile calm) |

Command: `go test -tags mutants ./internal/sim -run TestMutantsDetected -v` (also part of `scripts/run_tests_full.sh`), file `results/mutants.csv`. "Runs" counts simulated runs in seed order until the first failure, over the profiles that test uses.

The same question for the real-process runner: I built `kvserver` with mutant M9 (a Get is answered from the leader's local map) and ran the chaos pipeline for 12 runs of 30 s. 1 of them produced an `Illegal` history (the first was run 6). A simulated run catches M9 within 10 runs; a single real run is a much weaker detector, which is why the real runs are a complement to the simulator and not a replacement. Command `scripts/run_chaos_mutant.sh`, files `results/real_mutant_m9.csv` and `results/real_mutant_m9.txt`.

#### Performance

**Headline, as defined before I measured:** 5 replica processes of one group, `--fsync=sync`, 128-byte values, 10,000 uniformly random keys, 90 % Put / 10 % Get, localhost gRPC, open loop at 70 % of the closed-loop peak with latency taken from the intended send time (no coordinated omission). The peak was 5,233 ops/s, so I offered 3,663 ops/s: the cluster delivered **3,661 ops/s** (3,647 to 3,666 over 3 repetitions) at a **p99 of 1,356 ms** (1,029 to 2,667; p50 164.9 ms).

I do not trust that latency as a figure for the system. The p99 of the three repetitions spans 121 % of its median (I set 50 % as the limit for calling it stable), and the leader changed 7 times during those 3 runs: at 70 % of a peak measured with 1024 clients the two server cores are saturated, and I believe a starved heartbeat then triggers a spurious election (I did not trace it). So I added open-loop runs at lower load and runs without fsync (`openlow` and `opennone` stages, not the headline):

| open loop, 5 nodes, 128 B, 90 % Put | offered ops/s | achieved ops/s | p50 ms | p99 ms, median (min-max) | leader changes in 3 runs |
|---|---|---|---|---|---|
| fsync=sync, 30 % of peak | 1,570 | 1,569 | 114.4 | 990.1 (541.0-1,363) | 0 |
| fsync=sync, 50 % of peak | 2,616 | 2,613 | 165.4 | 832.2 (243.8-2,204) | 3 |
| fsync=sync, 70 % of peak (headline) | 3,663 | 3,661 | 164.9 | 1,356 (1,029-2,667) | 7 |
| fsync=none, 30 % of its own peak | 5,694 | 5,693 | 2.1 | 65.7 (59.3-495.9) | 1 |
| fsync=none, 70 % of its own peak | 13,285 | 13,261 | 145.1 | 1,214 (875.8-1,389) | 0 |

Reading the rows together: near saturation (70 %) the tail is queueing, with or without fsync (a p99 of about a second in both rows), and with fsync it also comes with leader changes. At moderate load the disk is what separates them: at 30 % of its peak the cluster without fsync answers with a p50 of 2.1 ms and a p99 of 65.7 ms, the durable one with a p50 of 114.4 ms and a p99 of 990.1 ms. The fsync probe taken before each cluster start (128-byte append plus fsync, 300 times) had a median between 3.6 and 30.0 ms and a p99 up to 156.4 ms, because other users write to the same device, and a write waits for a leader fsync, a follower fsync and the queue behind both. I report the numbers as measured; I would not call them a latency guarantee of the design, and I do not know what they would be on a quiet dedicated disk.

Closed loop (N clients, each sends its next request when the last returned; 5 s warm-up, 30 s measured, 3 repetitions interleaved across configurations; the table shows one client and the best concurrency per configuration, the other concurrencies are in `results/bench_table.md` and the plot):

| nodes | mix | fsync | value | clients | throughput ops/s, median (min-max) | p50 ms | p99 ms, median (min-max) | p99.9 ms | reps | host load (1 min) |
|---|---|---|---|---|---|---|---|---|---|---|
| 3 | write-heavy (90% Put) | sync | 128 B | 1 | 54 (28-60) | 16.2 | 47.9 (45.0-96.2) | 166.9 | 3 | 52-73 |
| 3 | write-heavy (90% Put) | sync | 128 B | 1024 | 7808 (6577-8630) | 113.0 | 388.0 (272.7-486.1) | 472.2 | 3 | 47-97 |
| 3 | write-heavy (90% Put) | none | 128 B | 1 | 2493 (1820-2864) | 0.2 | 3.7 (3.7-5.2) | 8.3 | 3 | 41-69 |
| 3 | write-heavy (90% Put) | none | 128 B | 1024 | 21443 (16364-23126) | 38.8 | 144.0 (141.1-193.1) | 265.6 | 3 | 48-63 |
| 5 | write-heavy (90% Put) | sync | 128 B | 1 | 22 (7-25) | 42.7 | 238.3 (115.4-715.9) | 935.6 | 3 | 43-67 |
| 5 | write-heavy (90% Put) | sync | 128 B | 1024 | 5233 (5039-6901) | 153.8 | 595.6 (415.0-609.4) | 708.0 | 3 | 48-71 |
| 5 | write-heavy (90% Put) | none | 128 B | 1 | 1416 (1404-1851) | 0.3 | 4.7 (3.9-4.8) | 9.5 | 3 | 47-62 |
| 5 | write-heavy (90% Put) | none | 128 B | 1024 | 18979 (14304-19737) | 45.4 | 190.9 (166.2-192.3) | 300.6 | 3 | 42-66 |
| 3 | read-heavy (90% Get) | sync | 128 B | 1 | 35 (32-105) | 26.8 | 65.5 (20.3-126.5) | 94.1 | 3 | 43-49 |
| 3 | read-heavy (90% Get) | sync | 128 B | 1024 | 9252 (5677-10650) | 93.8 | 464.7 (266.2-580.9) | 738.2 | 3 | 51-70 |
| 3 | read-heavy (90% Get) | none | 128 B | 1 | 1816 (1289-1938) | 0.2 | 5.3 (4.9-6.0) | 11.0 | 3 | 50-89 |
| 3 | read-heavy (90% Get) | none | 128 B | 256 | 18284 (14591-19672) | 10.6 | 57.1 (54.9-65.0) | 81.9 | 3 | 47-65 |
| 5 | read-heavy (90% Get) | sync | 128 B | 1 | 29 (26-32) | 31.2 | 87.1 (70.4-123.1) | 288.1 | 3 | 48-56 |
| 5 | read-heavy (90% Get) | sync | 128 B | 1024 | 9010 (5311-10855) | 101.4 | 354.3 (261.5-1415.2) | 515.5 | 3 | 45-58 |
| 5 | read-heavy (90% Get) | none | 128 B | 1 | 1460 (1349-1830) | 0.3 | 4.5 (4.1-4.9) | 9.2 | 3 | 49-59 |
| 5 | read-heavy (90% Get) | none | 128 B | 1024 | 17908 (16837-21553) | 48.8 | 168.4 (146.2-175.9) | 203.2 | 3 | 49-65 |
| 5 | write-heavy (90% Put) | sync | 128 B | open loop, 1570 ops/s offered | 1569 (1566-1569) | 114.4 | 990.1 (541.0-1362.6) | 1255.0 | 3 | 46-48 |
| 5 | write-heavy (90% Put) | sync | 128 B | open loop, 2616 ops/s offered | 2613 (2613-2621) | 165.4 | 832.2 (243.8-2204.0) | 1211.1 | 3 | 45-59 |
| 5 | write-heavy (90% Put) | sync | 128 B | open loop, 3663 ops/s offered | 3661 (3647-3666) | 164.9 | 1355.8 (1029.4-2666.9) | 1665.8 | 3 | 44-50 |
| 5 | write-heavy (90% Put) | none | 128 B | open loop, 5694 ops/s offered | 5693 (5690-5697) | 2.1 | 65.7 (59.3-495.9) | 101.3 | 3 | 51-62 |
| 5 | write-heavy (90% Put) | none | 128 B | open loop, 13285 ops/s offered | 13261 (13221-13281) | 145.1 | 1213.7 (875.8-1388.7) | 1304.8 | 3 | 60-62 |
| 3 | write-heavy (90% Put) | sync | 128 B | open loop, 5466 ops/s offered | 5465 (5254-5484) | 225.4 | 2019.4 (634.7-4324.8) | 2359.1 | 3 | 50-55 |

What the numbers say, within their spread:

- **fsync is the cost.** Peak write throughput with `--fsync=sync` is 5,233 ops/s on 5 nodes and 7,808 on 3; without fsync (unsafe, only to separate protocol cost from disk cost) 18,979 and 21,443. One client with fsync gets 22 ops/s on 5 nodes and 54 on 3, a leader fsync followed by a follower fsync, in sequence; group commit (one fsync for a whole batch) is what makes the many-client numbers possible.
- **Three nodes are faster than five**, as expected: the leader sends to and waits for more followers. The step from 3 to 5 nodes costs about a third of the peak with fsync and about a tenth without.
- **Reads are not cheaper than writes.** Reads go through the log (my decision D8), so the read-heavy peak (9,010 ops/s on 5 nodes with fsync) is the same order as the write-heavy one and the ranges overlap. This is the cost of the simplest correct read; ReadIndex or leases would change it and I did not build them.
- **Bigger values cost throughput:** with 1 KiB values and 64 clients, 5 nodes with fsync reach 466 ops/s (p99 640.8 ms), without fsync 2,630 ops/s.
- **The runs are noisy.** 23 of the 174 benchmark runs saw at least one leader change and 6 saw failed requests: a request without an answer after 5 s counts as an error and is not in the percentiles, so a stall of more than 5 s (every client of the point timed out once or twice) shows up only in the error column. Host load average during the runs was 38.5 to 101.6.

All rows and repetitions: `results/bench.csv`; summary of every point: `results/bench_summary.csv` and `results/bench_table.md`; the headline in `results/headline.json`. The fsync probe before every cluster start is in `results/fsync_probe.txt`, the machine in `results/system.txt`: Intel(R) Core(TM) Ultra 9 285K (24 cores on the host, replicas pinned to cores 0-1, load generator to core 2), Linux 6.8.0-149-generic, go1.27.5 linux/amd64, replicas and load generator all on localhost. Commands: `scripts/run_bench.sh` (everything, about 3 hours here), `python scripts/make_plots.py` (tables, plots). Date: 2026-12-10.

![throughput and p99 latency](results/throughput_latency.png)

#### Leader failover

Time from `kill -9` of the leader to the first committed write: one prober doing Puts, 200 ms per attempt, counting only requests sent after the kill. Half of the kills happen with 16 closed-loop writers running. 20 kills per configuration (80 in total).

| nodes | election timeout | load | kills | median ms | min | max | p95 |
|---|---|---|---|---|---|---|---|
| 3 | 150-300 ms | all | 20 | 282 | 205 | 1532 | 699 |
| 3 | 150-300 ms | loaded | 10 | 306 | 205 | 1532 | 1137 |
| 3 | 150-300 ms | quiescent | 10 | 258 | 206 | 592 | 551 |
| 3 | 300-600 ms | all | 20 | 499 | 378 | 1440 | 1389 |
| 3 | 300-600 ms | loaded | 10 | 541 | 403 | 1386 | 1317 |
| 3 | 300-600 ms | quiescent | 10 | 465 | 378 | 1440 | 1235 |
| 5 | 150-300 ms | all | 20 | 237 | 199 | 624 | 595 |
| 5 | 150-300 ms | loaded | 10 | 237 | 209 | 624 | 610 |
| 5 | 150-300 ms | quiescent | 10 | 245 | 199 | 424 | 420 |
| 5 | 300-600 ms | all | 20 | 449 | 342 | 898 | 778 |
| 5 | 300-600 ms | loaded | 10 | 580 | 342 | 898 | 841 |
| 5 | 300-600 ms | quiescent | 10 | 444 | 398 | 495 | 484 |

With the default election timeout of 300-600 ms the median failover is 499 ms on 3 nodes and 449 ms on 5; with 150-300 ms it is 282 and 237 ms. A kill after which one election was enough (the term rose by one) took a median of 366 ms (58 kills); when the term rose by two or more, so the first election did not produce a leader (a split vote, or a second election for another reason) and another timeout had to pass, the median was 639 ms (22 kills). Of the 7 kills slower than 800 ms, 7 needed two or more elections. Machine as above, replicas on two cores. Command `scripts/run_bench.sh` (stage `failover`), files `results/failover.csv`, `results/failover_summary.csv`, plot `results/failover.png`.

![failover](results/failover.png)

#### What a missing PreVote costs (experiment E9)

I did not build PreVote or CheckQuorum. In the simulator I cut one follower off for 10 s and reconnect it (200 seeds, 3 and 5 nodes): it climbed a median of 22.0 terms while isolated, the term of the cluster was raised in 200 of 200 runs (median +24.0), and the node that had been leading was replaced in 111 of 200 runs. All safety checks stayed green; the price is availability, not correctness. Command `RAFTKV_DISRUPT_SEEDS=200 RAFTKV_WRITE_RESULTS=1 go test ./internal/sim -run TestPreVoteDisruption` (also in `scripts/run_tests_full.sh`), file `results/prevote_disruption.csv`.

### A failure the harness found and I debugged

The single-group sweeps (3,000 seeds x 6 profiles per property) never produced it. The first run of the sharded simulator did: seed 264, `partitions` profile, own-key workload, 4 KiB snapshots. The run did not settle. It hit the budget of one million events at 9.5 s of virtual time, with 991,202 messages sent and only 74 client operations done in a group that was supposed to be serving traffic. On the fixed code the same seed finishes with 124,762 events, 79,633 messages and 418 operations (`scripts/run_failure_story.sh` replays both versions, output in `results/failure_story_seed264.txt`).

Symptom: a group of three where one replica was partitioned away and waiting for a snapshot, and the leader and the other follower drowning in their own queues. I first suspected the unbounded number of messages in flight, implemented a cap of 16 per follower, and it only changed how many messages were sent, not what the run did; with the real fix below the seed passes without any cap. So the cap was not the cause, and I removed it.

Root cause, by bisecting the Raft code: after every `Ready` the leader decides whether to call `broadcast` again with `commitNotSent`, which asks "has some follower not been told the current commit index?". A follower that waits for a snapshot learns the commit index from the snapshot, never through the path that records `sentCommit`, so for it the answer stayed "yes" for ever and every `Ready` of the leader sent a new round of messages, each of which produced more work. Fix (commit `f23c341`): `commitNotSent` skips followers that need a snapshot, and `broadcast` only sends when there is something to say (entries inside the window, an unsent commit index, a snapshot due). What I could not do is build a unit test that reproduces the storm with a leader alone (the obvious one passes on the old code too), and I did not trace the chain from the stuck flag to the message count message by message, so the seed, kept in `testdata/regress_seeds.json` and run by every test, is the regression test and the bisect is the evidence. The fix changed Raft traces, so I reran every sweep afterwards: all clean.

A smaller one from the same step: the first version of the sharded group polled the controller with a log `Query` every 50 ms. My final convergence check noticed that the idle controller kept growing its log and its replicas never reached the same applied index. Configurations never change after creation, so polling now reads the replica's own copy (`QUERY_LOCAL`) without a log write.

### Test strategy

| layer | what | where |
|---|---|---|
| unit | every Raft handler: vote rules, truncate / no-truncate, Figure 8 commit rule, conflict hints, snapshots; KV, controller, shard state machine, clerks, Porcupine model (rejects stale reads, lost updates, double appends) | `internal/*/..._test.go` |
| storage | torn tail at every byte offset, bit flip at every byte, crash at every step of the snapshot write and WAL rewrite, 100,000-operation load keeps the log bounded, fuzz | `internal/storage/...` |
| property | rebalance: balanced, minimal, deterministic | `internal/shardctrler` |
| simulation | safety checkers on every event, determinism (same seed, same trace hash), Porcupine on every history, catch-up, migration, mutants, regression seeds | `internal/sim` |
| real processes | the same histories with `kill -9`, cut links and a real disk; Maelstrom as a second, independent checker | `cmd/chaos`, `cmd/maelstrom-node` |

### What didn't work

- **A mutant the random faults never found.** Mutant M3 (the leader commits an earlier-term entry by counting replicas, the bug of Figure 8) *survived* the five random fault profiles (`scripts/run_m3_random_only.sh`, `results/mutant_m3_random_only.txt`: "survived 500 seeds x 5 profiles"). The reason is that a new leader appends its no-op at once and sends it with the older entries, so followers acknowledge both together and the commit counts the no-op; Figure 8 needs the old entry acknowledged alone, a leader killed before its no-op leaves, and a second kill right after. Random faults almost never line that up. I added a sixth, scripted `figure8` profile that sets exactly that up; it catches M3 after 36 runs. Lesson: a green safety suite says nothing about a bug the faults cannot reach, and the only way I found to know is to plant the bug.
- **A mutant the end-to-end tests rarely reach.** M8 (InstallSnapshot always discards the log suffix) is only detected by the invariant that checks Figure 13 rule 6 directly, after 684 runs (first at seed 98). The case it breaks, a follower that already holds entries beyond the snapshot receiving an InstallSnapshot, occurred in only 11 of the 2,100 KV runs with the 4 KiB threshold (column `snapshot_suffix_kept` of `results/linearizability.csv`). A linearizability check on the client side is a weak detector for a bug that needs a rare interleaving; the invariant and a unit test (`TestCompactAndInstallSnapshot`) are what catch it.
- **Two checker false positives, not Raft bugs.** The 3000-seed sweep (the 500-seed default never reached seeds 1076 and 1363) made LeaderCompleteness report a leader without a committed entry. A node had won the election of an old term late, with its vote responses queued behind a pause, after newer terms had already committed. Leader completeness only constrains leaders of terms greater than the commit term; the ledger now records the commit term. Both seeds are in `testdata/regress_seeds.json`. An earlier checker bug reported a log-matching violation between two correct nodes after an InstallSnapshot because my shadow copy kept an old entry's hash.
- **My own rebalance rule was not minimal.** The design I wrote first gave the "+1" shards to the first groups by id. The property test, which computes the true minimum movement by brute force, failed it: a Join could move more shards than necessary. The "+1" now goes to the groups that hold the most shards today.
- **Polling the controller through its log** (see above) and **a cap on messages in flight** (see above) were both dead ends.
- **A check that was wrong, not the store.** The first version of the own-key migration test sent its final reads through Porcupine in a history without writes and got "Illegal". Own-key runs now check the final values directly.
- **One real run is a weak detector.** With mutant M9 in real processes, 1 of 12 runs of 30 s produced an illegal history, against 10 simulated runs. I kept the simulator as the main evidence and the real runs as a check that the real disk, gRPC and process kills do not break anything.
- **The headline benchmark is not stable.** At 70 % of the closed-loop peak the p99 of three repetitions spans 121 % of its median and the leader changed 7 times (see Performance). The lower-load and no-fsync runs exist because the headline alone would have been misleading.
- **Reads through the log buy nothing.** The read-heavy mix is not faster than the write-heavy one (see Performance). That was my design decision, kept as the simplest correct baseline; a ReadIndex path would be the next thing to build and I did not build it.
- **No PreVote.** A node that comes back from a partition bumps the term of a healthy cluster in 200 of 200 simulated runs (see E9). I measured it instead of fixing it.
- **Maelstrom could only partition.** Version 0.2.4 has no kill nemesis, so my independent check does not exercise crashes. Another detail that mattered for the checker: when a follower forwards a request to the leader and leadership is lost after the proposal, the adapter answers with the indefinite error code 13 (the entry may still commit), not with a definite failure, because a "failed" answer for an operation that later takes effect would be a false statement to Maelstrom's checker.

## 3. Tech Stack, APIs, and Other Resources

- **Language:** Go 1.27 for the Raft core, services, simulator, runners and tools; Python for `scripts/make_plots.py`, `scripts/summarize_results.py` and `scripts/render_readme.py`; shell scripts for the runs.
- **Libraries:** gRPC and Protocol Buffers for the transport and wire format (generated code is committed under `internal/pb/`); Porcupine (`github.com/anishathalye/porcupine`) for linearizability checking; matplotlib and pandas for tables and plots only (`scripts/requirements.txt`).
- **Tools:** Maelstrom 0.2.4 (Jepsen's checker, needs Java 17, graphviz and gnuplot) as an independent check; `protoc` to regenerate the protobuf code (`scripts/gen_proto.sh`); Go's own fuzzing, race detector and `-tags mutants` build.
- **External APIs and datasets:** none. There is no external dataset: every history comes from a seed, a workload generator or a chaos run, and the results are the files under `results/`.
- **Prior work I credit:** Ongaro and Ousterhout, "In Search of an Understandable Consensus Algorithm" (Figure 2, Figure 8 and Figure 13 and the sections that `DESIGN.md` lists); Porcupine for the linearizability checker; Jepsen's Maelstrom for the independent check. `DESIGN.md` explains each piece and every place where I deviate from the paper.

## 4. Getting Started: Setup and Running Instructions

Prerequisites: Go 1.27; for plots and the README, Python with matplotlib and pandas; for Maelstrom, Java 17. Use three cores of a machine you can spare; the numbers in this README were taken on a loaded shared host, so expect different absolute values.

Build and run the tests (the quick run uses 25 safety seeds and 10 KV seeds):

```bash
. scripts/env.sh                               # Go toolchain, GOMAXPROCS=3
go build ./...
go test ./...                                  # quick run
go test -race ./internal/host ./internal/transport/...                     # race detector
```

Reproduce each result, with the files and commands named in section 2:

```bash
. scripts/env.sh                               # Go toolchain, GOMAXPROCS=3
RAFTKV_SEEDS=3000 RAFTKV_KV_SEEDS=300 RAFTKV_CATCHUP_SEEDS=300 RAFTKV_SHARD_SEEDS=300 scripts/run_tests_full.sh
                                               # full sweep, results/*.csv, 10 to 25 minutes on 3 cores, depending on the host load
RAFTKV_REPLAY=chaos:123 go test ./internal/sim -run TestReplay -v          # replay one seed
go test -tags mutants ./internal/sim -run TestMutantsDetected -v           # the mutants
scripts/run_chaos.sh                           # 30 + 10 real-process runs, about 50 minutes
scripts/run_chaos_mutant.sh                    # the same pipeline against mutant M9
scripts/run_bench.sh                           # benchmarks and failover, about three hours
scripts/run_maelstrom.sh                       # needs Java 17; puts graphviz and gnuplot into a separate conda env
scripts/run_m3_random_only.sh                  # mutant M3 against the random profiles only
scripts/run_failure_story.sh                   # replay seed 264 on the code before and after the fix
python scripts/make_plots.py                   # tables and plots from results/bench.csv and failover.csv
python scripts/render_readme.py                # this README, from docs/README.tmpl.md and results/
scripts/run_local_cluster.sh sharded           # nine local processes to play with, then bin/kvctl
```

## 5. How to Contribute and Report Issues

Open issues and pull requests at https://github.com/dangnguyenducanh/raft-kv. Before a pull request, run the checks I run before every commit:

```bash
. scripts/env.sh
test -z "$(gofmt -l .)"
go vet ./...
go vet -tags mutants ./...
scripts/lint_determinism.sh
go mod tidy
go test ./...
go test -race ./internal/host ./internal/transport/...
```

Numbers in this README come from `results/` through `docs/README.tmpl.md`: edit the template, not `README.md`, and run `python scripts/render_readme.py`. A change to the Raft code should also pass the simulator sweeps (`scripts/run_tests_full.sh`) and the mutant test.

## 6. Conclusion and License

The project shows that a Raft implementation driven by a deterministic simulator, invariant checkers and Porcupine can be tested hard enough to find real bugs (the failure above, a mutant the random faults never reached), and that planting bugs is the way to learn what a green suite does not cover. Its limits are below.

### What I would claim, and what I would not

- Every client history that the simulator or the real-process runner produced was linearizable under my Porcupine model, and Maelstrom's independent checker agreed on its runs. That says the tests did not find a violation; it is not a proof. The simulator is a model of the network and the disks, and the real runs only cut links in the application and kill processes (the OS keeps the page cache), so lost-unsynced-write bugs are covered by the simulator alone.
- The mutants show the checkers are not blind: 12 of 12 were caught, but one of them (M8) needed 684 runs and is rarely reached by the end-to-end tests (see "What didn't work").
- The performance numbers are for a localhost cluster on a shared machine, dominated by the fsync latency of a disk other people are using. They are good for comparing configurations against each other (3 against 5 nodes, fsync against none), not as absolute capacity figures.

### Limits

- Membership is fixed: no joint consensus, no learners. No PreVote, no CheckQuorum (cost measured above).
- Reads go through the log: a read costs the same as a write. No ReadIndex, no leases.
- InstallSnapshot sends the whole snapshot in one message (gRPC limit 64 MiB); a bigger state machine would need chunking.
- Sessions are never expired; no cross-shard transactions; a configuration that leaves a shard unassigned drops its data (the tests never remove the last group).
- A process kill is not a power loss, and links are cut by the application, not by iptables. Lost-unsynced-write bugs are only covered by the simulator, partitions in real processes only at the application level.
- The sharded simulator does not run the Raft-level invariant checkers (the single-group sweeps do, on the same package); it checks ownership, convergence of the replicas of each group and linearizability instead.
- Only histories in which every operation returned are checked (a client that cannot finish is a liveness failure). There are no pending operations in the Porcupine input.
- Maelstrom 0.2.4 only has the `partition` nemesis, so the independent check does not kill processes.
- Benchmarks: one machine, shared with other users, three pinned cores for servers and load generator together, and a disk that other users write to as well (fsync median between 3.6 and 30.0 ms across the probes taken before each cluster start).

### Next steps

ReadIndex or leases for reads, PreVote and CheckQuorum, chunked InstallSnapshot, and membership changes are the things I did not build and would build next; the measurements above say what the first two would change.

### License

MIT, see `LICENSE`. Porcupine, gRPC, Protocol Buffers and Maelstrom are third-party code and tools and keep their own licences.
