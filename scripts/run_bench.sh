#!/usr/bin/env bash
# Benchmarks of real processes (SPEC 8 and 9, E6 and E7). Replica processes run
# on cores 0-1, the load generator on core 2.
#   scripts/run_bench.sh                      everything (about 100 minutes on a quiet machine)
#   STAGES="failover" scripts/run_bench.sh    only some stages: system closed open openlow opennone failover
#   REPS=1 MEASURE=5s WARM=2s scripts/run_bench.sh      a short smoke run (use OUT_DIR=results/raw)
# Writes results/system.txt, fsync_probe.txt, bench.csv, failover.csv (appending: delete the
# files before a fresh run). Repetitions are the outer loop, so every configuration is measured
# once per round and slow drifts of the shared host hit all configurations alike.
set -euo pipefail
cd "$(dirname "$0")/.."
. scripts/env.sh
REPS="${REPS:-3}" WARM="${WARM:-5s}" MEASURE="${MEASURE:-30s}" OPEN_MEASURE="${OPEN_MEASURE:-60s}" TRIALS="${TRIALS:-20}"
STAGES="${STAGES:-system closed open openlow opennone failover}" OUT_DIR="${OUT_DIR:-results}"
SRV="0,1" GEN="2"
mkdir -p bin logs data "$OUT_DIR"
go build -o bin/kvserver ./cmd/kvserver
go build -o bin/bench ./cmd/bench
unset GOMAXPROCS   # let Go size itself from the pinned cores: 2 per replica process, 1 for the load generator
B="taskset -c $GEN bin/bench --server-cores $SRV --work data"
log() { echo "$(date -Is) load $(cut -d' ' -f1-3 /proc/loadavg) $*" | tee -a logs/bench.log; }
stage() { [[ " $STAGES " == *" $1 "* ]]; }

if stage system; then
  {
    echo "date: $(date -Is)"
    echo "cpu: $(grep -m1 'model name' /proc/cpuinfo | cut -d: -f2- | sed 's/^ //')"
    echo "host cores: $(nproc); replica processes pinned to cores $SRV, load generator to core $GEN (taskset)"
    echo "kernel: $(uname -sr)"
    echo "go: $(go version)"
    echo "memory: $(free -g | awk '/Mem:/ {print $2" GiB total"}')"
    echo "data filesystem: $(df -hT data | awk 'NR==2 {print $2", "$3" total, "$6" used"}')"
    echo "load average at start: $(cut -d' ' -f1-3 /proc/loadavg) (the host is shared with other users)"
    echo "GOMAXPROCS: unset (Go uses the number of pinned cores: 2 for the replicas, 1 for the load generator)"
    echo "snapshot threshold: 1 MiB (default), election ticks [30,60) of 10 ms, heartbeat 5 ticks"
    echo "workload: 10000 keys, uniform, values 128 B (and 1 KiB series), reads go through the Raft log"
    echo "fsync probe (128-byte append + fsync): $($B --mode probe | sed 's/^fsync probe[^:]*: //')"
  } | tee "$OUT_DIR/system.txt"
fi

if stage closed; then
  for rep in $(seq 1 "$REPS"); do
    for nodes in 3 5; do
      for fsync in sync none; do
        log "closed rep=$rep nodes=$nodes fsync=$fsync"
        echo "rep=$rep nodes=$nodes fsync=$fsync $(date -Is) $($B --mode probe)" >> "$OUT_DIR/fsync_probe.txt"
        $B --mode closed --nodes "$nodes" --fsync "$fsync" --mixes read,write --conc 1,4,16,64,256,1024 \
           --warm "$WARM" --measure "$MEASURE" --rep "$rep" --out "$OUT_DIR/bench.csv" 2>&1 | tee -a logs/bench.log
        $B --mode closed --nodes "$nodes" --fsync "$fsync" --mixes write --conc 64 --value-bytes 1024 \
           --warm "$WARM" --measure "$MEASURE" --rep "$rep" --out "$OUT_DIR/bench.csv" 2>&1 | tee -a logs/bench.log
      done
    done
  done
fi

if stage open; then
  # arrival rate = 70 % of the best closed-loop median of the same configuration
  for rep in $(seq 1 "$REPS"); do
    log "open rep=$rep"
    echo "open rep=$rep $(date -Is) $($B --mode probe)" >> "$OUT_DIR/fsync_probe.txt"
    $B --mode open --nodes 5 --fsync sync --mix write --peak-from "$OUT_DIR/bench.csv" --headline \
       --warm "$WARM" --measure "$OPEN_MEASURE" --rep "$rep" --out "$OUT_DIR/bench.csv" 2>&1 | tee -a logs/bench.log
    $B --mode open --nodes 3 --fsync sync --mix write --peak-from "$OUT_DIR/bench.csv" \
       --warm "$WARM" --measure "$OPEN_MEASURE" --rep "$rep" --out "$OUT_DIR/bench.csv" 2>&1 | tee -a logs/bench.log
  done
fi

if stage openlow; then
  # not the headline: the same open-loop run at 30 % and 50 % of the peak, because at 70 % the
  # 2-core cluster is saturated and the tail is dominated by queueing and spurious elections
  for rep in $(seq 1 "$REPS"); do
    for frac in 0.3 0.5; do
      log "openlow rep=$rep fraction=$frac"
      $B --mode open --nodes 5 --fsync sync --mix write --peak-from "$OUT_DIR/bench.csv" --fraction "$frac" \
         --warm "$WARM" --measure "$OPEN_MEASURE" --rep "$rep" --out "$OUT_DIR/bench.csv" 2>&1 | tee -a logs/bench.log
    done
  done
fi

if stage opennone; then
  # protocol cost without the shared disk: 5 nodes, fsync none, open loop at 30 % and 70 % of that configuration's peak
  for rep in $(seq 1 "$REPS"); do
    for frac in ${NONE_FRACTIONS:-0.3 0.7}; do
      log "opennone rep=$rep fraction=$frac"
      $B --mode open --nodes 5 --fsync none --mix write --peak-from "$OUT_DIR/bench.csv" --fraction "$frac" \
         --warm "$WARM" --measure "$OPEN_MEASURE" --rep "$rep" --out "$OUT_DIR/bench.csv" 2>&1 | tee -a logs/bench.log
    done
  done
fi

if stage failover; then
  for nodes in 3 5; do
    for ticks in 30,60 15,30; do
      log "failover nodes=$nodes ticks=$ticks"
      $B --mode failover --nodes "$nodes" --election-ticks "$ticks" --trials "$TRIALS" --out "$OUT_DIR/failover.csv" 2>&1 | tee -a logs/bench.log
    done
  done
fi
log "done"
