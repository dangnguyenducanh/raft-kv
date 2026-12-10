# PROGRESS

## Status
- [x] Spec written (`SPEC.md`), repo scaffold (`.gitignore`, `LICENSE`, `go.mod`/`go.sum`, `tools/`, `scripts/requirements.txt`).
- [ ] Step 1: Raft core, storage, transports, simulator, safety tests (M1 + M2)
- [ ] Step 2: KV service, exactly-once, Porcupine, snapshots (M3 + M4)
- [ ] Step 3: Sharding and production runtime (M5 + M6 runtime/chaos)
- [ ] Step 4: Benchmarks, optional extras, README (M6 benchmarks + M7 + M8)

No background jobs, no containers running.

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

## Facts checked while writing the spec (2026-12-10)
- protoc 37.0 zip, Maelstrom v0.2.4 tarball, raft.pdf, Porcupine README all reachable (HTTP 200).
- `go mod tidy` and `go mod verify` clean with grpc v1.85.1, protobuf v1.36.12, porcupine v1.3.1.
- fsync of a small append on the root NVMe: ~6.7 ms average at load average ~40.
- matplotlib 3.11 and pandas 3.1 present in `swecy`; race detector prerequisites (cgo, gcc) present.

## Measured results
None yet. The CV bullet placeholders [N], [X], [Y] stay unfilled until `results/` has the numbers (SPEC section 8).
