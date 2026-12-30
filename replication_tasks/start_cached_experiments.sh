#!/usr/bin/env bash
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
echo "exp.slice effective: $(cat /sys/fs/cgroup/$SLICE/cpuset.cpus.effective)"
echo "host root effective:  $(cat /sys/fs/cgroup/cpuset.cpus.effective)"

# Isolated partition roots reject direct task migration (EBUSY); tasks live in
# a child cgroup under the slice, which inherits the slice's cpuset.
RUN_CGROUP="/sys/fs/cgroup/$SLICE/run"
sudo mkdir -p "$RUN_CGROUP"

# Move this shell into exp.slice/run, then drop back to the invoking user and
# launch the two cached runners (2 workers each = 4 workers total).
sudo bash -c "echo \$\$ > $RUN_CGROUP/cgroup.procs; exec setpriv --reuid=$(id -u) --regid=$(id -g) --init-groups env HOME='$HOME' bash '$DATA/replication_tasks/run_cached_experiments_inside.sh'"
