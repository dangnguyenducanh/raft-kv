# PROGRESS

## Status
- [x] Spec written (`SPEC.md`), repo scaffold (`.gitignore`, `LICENSE`, `go.mod`/`go.sum`, `tools/`, `scripts/requirements.txt`).
- [x] Step 1: Raft core, storage, transports, simulator, safety tests (M1 + M2). Details below.
- [ ] Step 2: KV service, exactly-once, Porcupine, snapshots (M3 + M4)
- [ ] Step 3: Sharding and production runtime (M5 + M6 runtime/chaos)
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
