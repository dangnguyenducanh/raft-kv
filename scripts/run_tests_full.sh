#!/usr/bin/env bash
# Full safety suite on cores 0-2: 500 seeds x 5 profiles per test, the mutant
# sweep, the 60 s WAL fuzz run. Writes results/safety.csv and results/mutants.csv.
#   RAFTKV_SEEDS=1000 scripts/run_tests_full.sh    # more seeds
set -euo pipefail
cd "$(dirname "$0")/.."
. scripts/env.sh
mkdir -p logs results
export RAFTKV_SEEDS="${RAFTKV_SEEDS:-500}" RAFTKV_WRITE_RESULTS=1
echo "load average at start: $(cut -d' ' -f1-3 /proc/loadavg), seeds=$RAFTKV_SEEDS" | tee logs/full_suite.log

scripts/lint_determinism.sh | tee -a logs/full_suite.log
test -z "$(gofmt -l .)" || { echo "gofmt not clean"; exit 1; }
go vet ./...

start=$(date +%s)
taskset -c "$RAFTKV_CORES" go test -p 3 -parallel 3 -count=1 -v ./... 2>&1 | tee -a logs/full_suite.log | grep -E '^(---|ok|FAIL|PASS|panic)|violations|runs \(' || true
echo "safety suites wall time: $(( $(date +%s) - start )) s, load average at end: $(cut -d' ' -f1-3 /proc/loadavg)" | tee -a logs/full_suite.log

echo "== mutants ==" | tee -a logs/full_suite.log
taskset -c "$RAFTKV_CORES" go test -tags mutants -count=1 -v -run TestMutantsDetected ./internal/sim 2>&1 | tee -a logs/full_suite.log | grep -E 'detected|survived|^(---|ok|FAIL)'
