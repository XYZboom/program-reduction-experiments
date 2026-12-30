#!/usr/bin/env bash
set -euo pipefail
DATA="${EXPERIMENT_ROOT:-$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)}"
TASKS="$DATA/replication_tasks"
CACHE_DB="${CACHE_DB:-$DATA/cache_pilot/oracle_cache_v2.sqlite}"
mkdir -p "$(dirname "$CACHE_DB")"

export CACHE_ENABLED=1
export CACHE_DB
export CACHE_MODE=warm
export PREDICT_CPUS=1
export PREDICT_SERIAL_ORACLE=1
export PREDICT_CGROUP_PARENT=exp.slice
export MAX_WORKERS=2
export ORACLE_CPU_BASE=8
export REDUCER_CPU_BASE=12
# Queue the two repaired javac entries after all unaffected entries.
export ENTRY_DEFER="${ENTRY_DEFER:-javac-8242022,javac-8319461}"

# CDD/ProbDD: slots 0,1
CDD_LOG="$TASKS/cdd_probbd_cached_runner.log"
CDD_PID="$TASKS/cdd_probbd_cached_runner.pid"
if [ -f "$CDD_PID" ] && kill -0 "$(cat "$CDD_PID")" 2>/dev/null; then
  echo "CDD/ProbDD runner already running pid=$(cat "$CDD_PID")"
else
  RUN_ROOT="$DATA/replication_runs/cdd_probbd_cached" \
  SLOT_BASE=0 \
  nohup python3 "$TASKS/run_cdd_probbd_full.py" >> "$CDD_LOG" 2>&1 < /dev/null &
  echo $! > "$CDD_PID"
  echo "started CDD/ProbDD pid=$(cat "$CDD_PID") log=$CDD_LOG"
fi

# WDD/SFC: slots 2,3
WDD_LOG="$TASKS/wdd_sfc_cached_runner.log"
WDD_PID="$TASKS/wdd_sfc_cached_runner.pid"
if [ -f "$WDD_PID" ] && kill -0 "$(cat "$WDD_PID")" 2>/dev/null; then
  echo "WDD/SFC runner already running pid=$(cat "$WDD_PID")"
else
  RUN_ROOT="$DATA/replication_runs/wdd_sfc_cached" \
  SLOT_BASE=2 \
  nohup python3 "$TASKS/run_wdd_sfc_tasks.py" >> "$WDD_LOG" 2>&1 < /dev/null &
  echo $! > "$WDD_PID"
  echo "started WDD/SFC pid=$(cat "$WDD_PID") log=$WDD_LOG"
fi
