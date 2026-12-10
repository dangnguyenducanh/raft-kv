#!/usr/bin/env bash
# Independent check (SPEC M7, E10): Jepsen's Maelstrom lin-kv workload against a
# 3-node group of my Raft KV (cmd/maelstrom-node). Maelstrom's checker, not my
# Porcupine model, decides whether the history is linearizable.
#   scripts/run_maelstrom.sh              12 runs of 60 s (partition nemesis every 5 s)
#   RUNS=2 TIME_LIMIT=15 scripts/run_maelstrom.sh      a short smoke run
# Needs Java 17 and, for Maelstrom's plots, graphviz and gnuplot. Those are put into a
# separate conda environment (raft-kv-maelstrom); the shared swecy environment is not touched.
# Writes results/maelstrom.csv (appending: delete it before a fresh run).
set -euo pipefail
cd "$(dirname "$0")/.."
. scripts/env.sh
RUNS="${RUNS:-12}" TIME_LIMIT="${TIME_LIMIT:-60}" RATE="${RATE:-50}" NEMESIS="${NEMESIS:-partition}"
VER=v0.2.4
mkdir -p tools/maelstrom logs data results
if [ ! -x tools/maelstrom/maelstrom/maelstrom ]; then
  curl -sSL -o tools/maelstrom/maelstrom.tar.bz2 "https://github.com/jepsen-io/maelstrom/releases/download/$VER/maelstrom.tar.bz2"
  tar -xjf tools/maelstrom/maelstrom.tar.bz2 -C tools/maelstrom
fi
ENVDIR="$HOME/miniconda3/envs/raft-kv-maelstrom"
if [ ! -x "$ENVDIR/bin/gnuplot" ]; then
  "$HOME/miniconda3/bin/conda" create -y -q -n raft-kv-maelstrom -c conda-forge gnuplot graphviz
fi
export PATH="$ENVDIR/bin:$PATH"
go build -o bin/maelstrom-node ./cmd/maelstrom-node
M=tools/maelstrom/maelstrom/maelstrom
[ -f results/maelstrom.csv ] || echo "run,nemesis,time_limit_s,rate,valid,ok_ops,fail_ops,info_ops,load_avg,unix_time" > results/maelstrom.csv
for i in $(seq 1 "$RUNS"); do
  export RAFTKV_MAELSTROM_DIR="$(mktemp -d data/maelstrom-XXXXXX)"
  log="logs/maelstrom_$i.log"
  set +e
  taskset -c 0-2 "$M" test -w lin-kv --bin scripts/maelstrom-node.sh --node-count 3 --time-limit "$TIME_LIMIT" \
    --concurrency 4n --nemesis "$NEMESIS" --nemesis-interval 5 --rate "$RATE" > "$log" 2>&1
  set -e
  res=store/lin-kv/latest/results.edn
  valid=$(grep -m1 -o ':valid? [a-z:]*' "$res" | head -1 | awk '{print $2}')
  okc=$(grep -o ':ok-count [0-9]*' "$res" | head -1 | awk '{print $2}')
  failc=$(grep -o ':fail-count [0-9]*' "$res" | head -1 | awk '{print $2}')
  infoc=$(grep -o ':info-count [0-9]*' "$res" | head -1 | awk '{print $2}')
  echo "$i,$NEMESIS,$TIME_LIMIT,$RATE,${valid:-unknown},${okc:-},${failc:-},${infoc:-},$(cut -d' ' -f1-3 /proc/loadavg | tr ' ' '/'),$(date +%s)" | tee -a results/maelstrom.csv
done
