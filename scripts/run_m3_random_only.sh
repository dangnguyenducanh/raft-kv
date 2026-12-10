#!/usr/bin/env bash
# What do the five random fault profiles alone detect of mutant M3 (Figure 8)? The scripted
# `figure8` profile is left out and the first 500 seeds are searched. Expected: M3 survives.
# Writes results/mutant_m3_random_only.txt (does not touch results/mutants.csv).
set -euo pipefail
cd "$(dirname "$0")/.."
. scripts/env.sh
echo "load average at start: $(cut -d' ' -f1-3 /proc/loadavg); 500 seeds x 5 random profiles, mutant M3, no figure8 profile" | tee results/mutant_m3_random_only.txt
RAFTKV_NO_FIGURE8=1 RAFTKV_MUTANT_ONLY=M3 taskset -c 0-2 go test -tags mutants -count=1 -v -run TestMutantsDetected ./internal/sim 2>&1 \
  | grep -E 'M3|detected|survived|^(---|ok|FAIL)' | tee -a results/mutant_m3_random_only.txt || true
