#!/usr/bin/env bash
# Launch the adaptive memory-gated scheduler (8 core-pair slots, initial 4).
# Do NOT run while the old static cached runners are active; the scheduler
# refuses to start if either old runner pid is alive.
set -euo pipefail
DATA="${EXPERIMENT_ROOT:-$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)}"
SLICE="${EXP_SLICE:-exp.slice}"
CPULIST="${EXP_CPUS:-8-15,24-31}"
if [ ! -d "/sys/fs/cgroup/$SLICE" ]; then
  sudo mkdir "/sys/fs/cgroup/$SLICE"
  echo "$CPULIST" | sudo tee "/sys/fs/cgroup/$SLICE/cpuset.cpus.exclusive" >/dev/null
  echo isolated | sudo tee "/sys/fs/cgroup/$SLICE/cpuset.cpus.partition" >/dev/null
fi
part=$(cat "/sys/fs/cgroup/$SLICE/cpuset.cpus.partition" 2>/dev/null || true)
if [ "$part" != "isolated" ]; then
  echo "ERROR: /sys/fs/cgroup/$SLICE partition is '$part', expected isolated" >&2
  exit 1
fi
RUN_CGROUP="/sys/fs/cgroup/$SLICE/run"
sudo mkdir -p "$RUN_CGROUP"

sudo bash -c "echo \$\$ > $RUN_CGROUP/cgroup.procs; exec setpriv --reuid=$(id -u) --regid=$(id -g) --init-groups env HOME='$HOME' bash '$DATA/replication_tasks/run_adaptive_inside.sh'"
