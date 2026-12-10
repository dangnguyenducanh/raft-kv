#!/usr/bin/env bash
# The failure story in the README: replay the sharded simulator run that exposed the leader's
# re-broadcast storm (seed 264, `partitions` profile, own-key workload, 4 KiB snapshots) on the
# current code and on the same code with the fix of commit f23c341 reverted.
# Writes results/failure_story_seed264.txt. Runs on cores 0-2.
set -euo pipefail
cd "$(dirname "$0")/.."
. scripts/env.sh
out=results/failure_story_seed264.txt
w=data/story
rm -rf "$w"; git worktree prune
git worktree add --detach "$w" HEAD >/dev/null
trap 'git worktree remove --force "$w" >/dev/null 2>&1 || true' EXIT
git show f23c341 -- internal/raft/raft.go | git -C "$w" apply -R
run() {
  (cd "$1" && RAFTKV_REPLAY_SHARD=partitions:264:4096:own taskset -c 0-2 go test ./internal/sim -run TestReplayShard -v -count=1 2>&1) \
    | grep -E 'event budget|^(--- |ok|FAIL|PASS)|history [0-9]+ ops|Messages|messages' | cut -c1-400 || true
}
{
  echo "load average at start: $(cut -d' ' -f1-3 /proc/loadavg)"
  echo "== current code (fix of f23c341 applied) =="; run .
  echo "== same code with the fix of f23c341 reverted =="; run "$w"
} | tee "$out"
