#!/usr/bin/env python3
"""One-shot handoff: wait for the draining adaptive scheduler to finish all
active tasks, then start the entry-serialized scheduler and become its watchdog.

The currently running scheduler (started before SERIALIZE_BY_ENTRY=1 existed)
was sent SIGTERM: it stops launching new tasks and drains its 8 active tasks.
This process waits for that drain, starts a new scheduler with the new policy,
and execs watch_adaptive_experiments.py so the resident supervisor remains
the resident watchdog.
"""
import datetime
import os
import subprocess
import sys
import time
from pathlib import Path

TASKS = Path(__file__).resolve().parent
DATA = TASKS.parent
SCHED_PID = TASKS / 'adaptive_scheduler.pid'
SCHED_LOG = TASKS / 'adaptive_scheduler.log'
START = TASKS / 'start_adaptive_cached.sh'
WATCH = TASKS / 'watch_adaptive_experiments.py'
LOG = TASKS / 'handoff_adaptive.log'
TASK_CG_ROOT = Path('/sys/fs/cgroup/exp.slice/tasks')


def log(msg):
    line = f"{datetime.datetime.now().isoformat(timespec='seconds')} {msg}"
    print(line, flush=True)
    try:
        with LOG.open('a') as f:
            f.write(line + '\n')
    except Exception:
        pass


def alive(pid):
    if not pid or pid <= 0:
        return False
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True


def read_pid():
    try:
        return int(SCHED_PID.read_text().strip())
    except Exception:
        return 0


def task_leftovers():
    if not TASK_CG_ROOT.is_dir():
        return []
    return [p.name for p in TASK_CG_ROOT.iterdir()
            if p.is_dir() and p.name.startswith('t')]


def main():
    old = read_pid()
    log(f"HANDOFF_START old_scheduler_pid={old}")
    if old and alive(old):
        while alive(old):
            time.sleep(5)
        log(f"HANDOFF_OLD_SCHEDULER_EXITED pid={old}")
    else:
        log("HANDOFF_NO_OLD_SCHEDULER_ALIVE")

    left = task_leftovers()
    if left:
        log(f"HANDOFF_TASK_CGROUPS_LEFT {left}; refusing to start new scheduler")
        return 2

    before = SCHED_LOG.stat().st_size if SCHED_LOG.exists() else 0
    env = os.environ.copy()
    env['SERIALIZE_BY_ENTRY'] = '1'
    r = subprocess.run(['bash', str(START)], cwd=str(DATA), env=env,
                       stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                       text=True, timeout=120)
    log(f"HANDOFF_START_NEW rc={r.returncode} out={r.stdout.strip()[-500:]}")
    if r.returncode != 0:
        return 2
    deadline = time.time() + 60
    newpid = 0
    started = False
    while time.time() < deadline:
        newpid = read_pid()
        text = ''
        if SCHED_LOG.exists():
            with SCHED_LOG.open('rb') as f:
                f.seek(before)
                text = f.read().decode('utf-8', 'replace')
        if newpid and alive(newpid) and 'SCHEDULER_START' in text:
            started = True
            break
        time.sleep(0.5)
    if not started:
        log(f"HANDOFF_NEW_SCHEDULER_FAILED pid={newpid} alive={alive(newpid)}")
        return 2
    log(f"HANDOFF_SWITCHED old={old} new={newpid} entry_serialization=1")
    os.execv(sys.executable, [sys.executable, str(WATCH)])
    return 0


if __name__ == '__main__':
    sys.exit(main())
