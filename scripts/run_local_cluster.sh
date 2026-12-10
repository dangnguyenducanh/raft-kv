#!/usr/bin/env bash
# Start a local cluster of real processes for hand testing (replicas pinned to cores 0-1).
#   scripts/run_local_cluster.sh kv        one group of 3 replicas on ports 7101-7103
#   scripts/run_local_cluster.sh sharded   controller g100 (3) + groups g1 and g2 (3 each), ports 7101-7109
#   scripts/run_local_cluster.sh stop      stop what this script started
# Then, for example:
#   bin/kvctl --servers 127.0.0.1:7101,127.0.0.1:7102,127.0.0.1:7103 put k v
#   bin/kvctl --book data/local/book.txt --ctrl g100 join g1 g2
#   bin/kvctl --book data/local/book.txt --ctrl g100 put k v
# Data lives in data/local (gitignored); the replicas run with --admin.
set -euo pipefail
cd "$(dirname "$0")/.."
. scripts/env.sh
D=data/local
stop() { if [ -f "$D/pids" ]; then xargs -r kill < "$D/pids" 2>/dev/null || true; rm -f "$D/pids"; fi; }
case "${1:-kv}" in
  stop) stop; exit 0;;
  kv|sharded) ;;
  *) echo "usage: $0 kv|sharded|stop"; exit 2;;
esac
stop
go build -o bin/kvserver ./cmd/kvserver
go build -o bin/kvctl ./cmd/kvctl
mkdir -p "$D"
find "$D" -mindepth 1 -delete
if [ "$1" = kv ]; then
  printf 'g1/n1=127.0.0.1:7101\ng1/n2=127.0.0.1:7102\ng1/n3=127.0.0.1:7103\n' > "$D/book.txt"
  specs="kv:1:1 kv:1:2 kv:1:3"
else
  { for i in 1 2 3; do echo "g100/n$i=127.0.0.1:710$i"; echo "g1/n$i=127.0.0.1:710$((i+3))"; echo "g2/n$i=127.0.0.1:710$((i+6))"; done; } > "$D/book.txt"
  specs="ctrl:100:1 ctrl:100:2 ctrl:100:3 shardkv:1:1 shardkv:1:2 shardkv:1:3 shardkv:2:1 shardkv:2:2 shardkv:2:3"
fi
for s in $specs; do
  IFS=: read -r kind g id <<< "$s"
  extra=()
  [ "$kind" = shardkv ] && extra=(--ctrl g100/n1,g100/n2,g100/n3)
  taskset -c 0,1 bin/kvserver --kind "$kind" --group "$g" --id "$id" --book "$D/book.txt" --data "$D/g${g}n${id}" --admin "${extra[@]}" \
    > "$D/g${g}n${id}.log" 2>&1 &
  echo $! >> "$D/pids"
done
echo "started $(wc -l < "$D/pids") replicas; book: $D/book.txt; stop with: $0 stop"
