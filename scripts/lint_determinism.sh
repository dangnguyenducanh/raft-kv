#!/usr/bin/env bash
# Determinism lint (SPEC D2): the protocol packages must not use goroutines,
# wall-clock time, sync primitives or the global math/rand generator, because
# any of them would make one seed replay differently. Test files are exempt.
set -euo pipefail
cd "$(dirname "$0")/.."
fail=0

# packages that must be pure state machines: no time, sync, goroutines
pure=(internal/raft internal/storage internal/rsm internal/kv internal/shardctrler internal/shardkv internal/replica internal/enc internal/client internal/linz)
for d in "${pure[@]}"; do
  [ -d "$d" ] || continue
  files=$(find "$d" -name '*.go' ! -name '*_test.go' ! -path '*/wal/*' ! -path '*/linz/check.go')
  [ -n "$files" ] || continue
  if grep -nE '"(time|sync|sync/atomic|math/rand|crypto/rand)"|^\s*go [a-zA-Z(]|\bselect \{' $files; then
    echo "determinism: forbidden import or goroutine in $d (see lines above)"; fail=1
  fi
done

# every package that draws random numbers must use an explicit *rand.Rand, never the global functions
all=$(find internal -name '*.go' ! -name '*_test.go' ! -path 'internal/pb/*' ! -path 'internal/transport/*' ! -path 'internal/host/*')
if grep -nE '\brand\.(Int|IntN|Int64|Int64N|Uint32|Uint64|UintN|Float64|Float32|Perm|Shuffle|N)\(' $all; then
  echo "determinism: global math/rand function used (use a seeded *rand.Rand)"; fail=1
fi

# the simulator must never read the wall clock
if grep -nE 'time\.(Now|Since|Until|Sleep|After|AfterFunc|NewTimer|NewTicker|Tick)\b' $(find internal/sim -name '*.go' ! -name '*_test.go'); then
  echo "determinism: wall clock used inside internal/sim"; fail=1
fi
[ "$fail" = 0 ] && echo "determinism lint: clean"
exit "$fail"
