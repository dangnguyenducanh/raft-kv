#!/usr/bin/env bash
# 60 s native fuzz run of WAL recovery on one core; summary goes to results/wal_fuzz.txt.
set -euo pipefail
cd "$(dirname "$0")/.."
. scripts/env.sh
mkdir -p logs results
taskset -c "${RAFTKV_FUZZ_CORE:-0}" go test -run '^$' -fuzz FuzzOpen -fuzztime 60s ./internal/storage/wal 2>&1 | tee logs/fuzz_wal.log
{
  echo "FuzzOpen, 60 s, 1 core; load average at end: $(cut -d' ' -f1-3 /proc/loadavg); $(date -I)"
  grep -E 'fuzz: elapsed: 1m0s|^(PASS|FAIL|ok)' logs/fuzz_wal.log | tail -3
} | tee results/wal_fuzz.txt
