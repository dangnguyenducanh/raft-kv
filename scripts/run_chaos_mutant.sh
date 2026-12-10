#!/usr/bin/env bash
# Do the real-process runs bite? The same chaos pipeline as run_chaos.sh against a build with
# mutant M9 (a Get is answered from the leader's local map, not through the log).
#   scripts/run_chaos_mutant.sh           12 runs of 30 s
# Writes results/real_mutant_m9.csv (one row per run) and results/real_mutant_m9.txt (chaos output).
set -euo pipefail
cd "$(dirname "$0")/.."
. scripts/env.sh
RUNS="${RUNS:-12}" DURATION="${DURATION:-30s}" SEED="${SEED:-100}"
mkdir -p bin logs results data
go build -tags mutants -o bin/kvserver_m9 ./cmd/kvserver
go build -o bin/chaos ./cmd/chaos
rm -f results/real_mutant_m9.csv
echo "load average at start: $(cut -d' ' -f1-3 /proc/loadavg), mutant M9, runs=$RUNS duration=$DURATION seed=$SEED" | tee results/real_mutant_m9.txt
RAFTKV_MUTANT=M9 taskset -c 2 bin/chaos --bin bin/kvserver_m9 --server-cores 0,1 --runs "$RUNS" --duration "$DURATION" --seed "$SEED" \
  --logs data/chaos_mut/fail --out results/real_mutant_m9.csv 2>&1 | tee -a results/real_mutant_m9.txt || true
rm -f bin/kvserver_m9
