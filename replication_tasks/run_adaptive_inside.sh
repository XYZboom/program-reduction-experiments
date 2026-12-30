#!/usr/bin/env bash
set -euo pipefail
DATA="${EXPERIMENT_ROOT:-$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)}"
TASKS="$DATA/replication_tasks"
LOG="$TASKS/adaptive_scheduler.log"
PID="$TASKS/adaptive_scheduler.pid"
export CACHE_ENABLED=1
export CACHE_DB="$DATA/cache_pilot/oracle_cache_v2.sqlite"
export CACHE_MODE=warm
export PREDICT_CPUS=1
export PREDICT_SERIAL_ORACLE=1
export PREDICT_CGROUP_PARENT=exp.slice
export ENTRY_DEFER="${ENTRY_DEFER:-javac-8242022,javac-8319461}"
export CDD_RUN_ROOT="${CDD_RUN_ROOT:-$DATA/replication_runs/cdd_probbd_cached}"
export WDD_RUN_ROOT="${WDD_RUN_ROOT:-$DATA/replication_runs/wdd_sfc_cached}"
export MAX_WORKERS="${MAX_WORKERS:-8}"
export INITIAL_WORKERS="${INITIAL_WORKERS:-4}"
export ORACLE_CPU_BASE="${ORACLE_CPU_BASE:-8}"
export REDUCER_CPU_BASE="${REDUCER_CPU_BASE:-24}"
export MEMORY_RESERVE_BYTES="${MEMORY_RESERVE_BYTES:-8589934592}"
export RAMP_OBSERVE_SECONDS="${RAMP_OBSERVE_SECONDS:-60}"
export HEAVY_ENTRIES="${HEAVY_ENTRIES:-javac-8242022,javac-8319461}"
export HEAVY_MAX_ACTIVE="${HEAVY_MAX_ACTIVE:-2}"
export UNKNOWN_MAX_ACTIVE_PER_ENTRY="${UNKNOWN_MAX_ACTIVE_PER_ENTRY:-1}"
export SERIALIZE_BY_ENTRY="${SERIALIZE_BY_ENTRY:-1}"

if [ -f "$PID" ] && kill -0 "$(cat "$PID")" 2>/dev/null; then
  echo "adaptive scheduler already running pid=$(cat "$PID")"
  exit 0
fi
cd "$DATA"
nohup python3 "$TASKS/run_adaptive_cached.py" >> "$LOG" 2>&1 < /dev/null &
echo $! > "$PID"
echo "started adaptive scheduler pid=$(cat "$PID") log=$LOG"
