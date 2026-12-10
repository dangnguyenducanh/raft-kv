#!/usr/bin/env bash
# Full suite on cores 0-2: the Raft safety sweep (RAFTKV_SEEDS seeds x 6 profiles
# per test), the KV linearizability sweep (RAFTKV_KV_SEEDS seeds x 7 profiles x 2
# snapshot settings, every history checked by Porcupine), the snapshot catch-up
# test (RAFTKV_CATCHUP_SEEDS seeds) and the mutant sweep M1-M12.
# Also the sharded sweep and the PreVote-disruption experiment (E9, RAFTKV_DISRUPT_SEEDS seeds).
# Writes results/safety.csv, linearizability.csv, snapshot_catchup.csv, sharded_linearizability.csv,
# prevote_disruption.csv, mutants.csv.
#   RAFTKV_SEEDS=3000 RAFTKV_KV_SEEDS=300 scripts/run_tests_full.sh
set -euo pipefail
cd "$(dirname "$0")/.."
. scripts/env.sh
mkdir -p logs results
export RAFTKV_SEEDS="${RAFTKV_SEEDS:-500}" RAFTKV_KV_SEEDS="${RAFTKV_KV_SEEDS:-300}" RAFTKV_CATCHUP_SEEDS="${RAFTKV_CATCHUP_SEEDS:-300}" RAFTKV_SHARD_SEEDS="${RAFTKV_SHARD_SEEDS:-300}" RAFTKV_DISRUPT_SEEDS="${RAFTKV_DISRUPT_SEEDS:-200}" RAFTKV_WRITE_RESULTS=1
echo "load average at start: $(cut -d' ' -f1-3 /proc/loadavg), seeds=$RAFTKV_SEEDS kv_seeds=$RAFTKV_KV_SEEDS catchup_seeds=$RAFTKV_CATCHUP_SEEDS shard_seeds=$RAFTKV_SHARD_SEEDS" | tee logs/full_suite.log

scripts/lint_determinism.sh | tee -a logs/full_suite.log
test -z "$(gofmt -l .)" || { echo "gofmt not clean"; exit 1; }
go vet ./...

start=$(date +%s)
taskset -c "$RAFTKV_CORES" go test -p 3 -parallel 3 -count=1 -timeout 0 -v ./... 2>&1 | tee -a logs/full_suite.log | grep -E '^(---|ok|FAIL|PASS|panic)|violations|runs \(|histories|TOTAL|snapshots installed|shard installs' || true
echo "safety suites wall time: $(( $(date +%s) - start )) s, load average at end: $(cut -d' ' -f1-3 /proc/loadavg)" | tee -a logs/full_suite.log

echo "== mutants ==" | tee -a logs/full_suite.log
taskset -c "$RAFTKV_CORES" go test -tags mutants -count=1 -timeout 0 -v -run TestMutantsDetected ./internal/sim 2>&1 | tee -a logs/full_suite.log | grep -E 'detected|survived|^(---|ok|FAIL)'
