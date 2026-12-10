#!/usr/bin/env bash
# Real-process chaos (SPEC M6 a): kvserver processes on localhost with real
# disks and real gRPC, SIGKILL of replicas (leaders included), link cuts through
# the Admin service, restarts, client histories checked by Porcupine.
#   scripts/run_chaos.sh            30 runs of a 5-replica group + 10 sharded runs, 60 s of faults each
#   RUNS=3 SHARDED_RUNS=1 DURATION=15s scripts/run_chaos.sh      a short smoke run
# Replicas run on cores 0-1, the chaos process (clients, nemesis, Porcupine) on core 2.
# Writes results/real_linearizability.csv and results/sharded_real_linearizability.csv.
set -euo pipefail
cd "$(dirname "$0")/.."
. scripts/env.sh
RUNS="${RUNS:-30}" SHARDED_RUNS="${SHARDED_RUNS:-10}" DURATION="${DURATION:-60s}" SEED="${SEED:-1}"
mkdir -p bin logs results data
go build -o bin/kvserver ./cmd/kvserver
go build -o bin/chaos ./cmd/chaos
echo "load average at start: $(cut -d' ' -f1-3 /proc/loadavg), runs=$RUNS sharded_runs=$SHARDED_RUNS duration=$DURATION" | tee logs/chaos.log
if [ "$RUNS" -gt 0 ]; then
  taskset -c 2 bin/chaos --bin bin/kvserver --server-cores 0,1 --runs "$RUNS" --duration "$DURATION" --seed "$SEED" \
    --out results/real_linearizability.csv 2>&1 | tee -a logs/chaos.log
fi
if [ "$SHARDED_RUNS" -gt 0 ]; then
  taskset -c 2 bin/chaos --bin bin/kvserver --server-cores 0,1 --sharded --runs "$SHARDED_RUNS" --duration "$DURATION" --seed "$((SEED + 1000))" \
    --out results/sharded_real_linearizability.csv 2>&1 | tee -a logs/chaos.log
fi
echo "load average at end: $(cut -d' ' -f1-3 /proc/loadavg)" | tee -a logs/chaos.log
