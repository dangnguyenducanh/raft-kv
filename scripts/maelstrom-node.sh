#!/usr/bin/env bash
# Entry point Maelstrom starts for every node (--bin). RAFTKV_MAELSTROM_DIR is the
# per-run directory for the nodes' write-ahead logs (set by run_maelstrom.sh).
cd "$(dirname "$0")/.."
exec taskset -c "${RAFTKV_CORES:-0-2}" bin/maelstrom-node "${RAFTKV_MAELSTROM_DIR:?}"
