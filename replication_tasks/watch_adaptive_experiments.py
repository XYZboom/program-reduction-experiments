#!/usr/bin/env python3
"""Resident watchdog for the adaptive memory-gated scheduler.

Not cron: a single resident process watches adaptive_scheduler.pid/log, the
scheduler's result ledgers and per-task cgroups.  It auto-restarts only a
clearly dead scheduler (budget 3/hour, 120s cooldown).  Systemic/ambiguous
failures stop the scheduler, write an incident bundle and exit 2 so the
supervisor journal notification wakes the operator for analysis.
"""
import datetime
import json
import os
import shutil
import signal
import subprocess
import sys
import time
from pathlib import Path

TASKS_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(TASKS_DIR))
import watch_cached_experiments as old  # reuse read-only helpers/incident builder

DATA = TASKS_DIR.parent
TASKS = TASKS_DIR
START = TASKS / 'start_adaptive_cached.sh'
INCIDENTS = TASKS / 'incidents'
STATE_FILE = TASKS / 'adaptive_watchdog_state.json'
WPID = TASKS / 'adaptive_watchdog.pid'
SCHED_PID = TASKS / 'adaptive_scheduler.pid'
SCHED_LOG = TASKS / 'adaptive_scheduler.log'
TASK_CGROUP_ROOT = Path('/sys/fs/cgroup/exp.slice/tasks')
RUNS = ['replication_runs/cdd_probbd_cached', 'replication_runs/wdd_sfc_cached']

INTERVAL = float(os.environ.get('ADAPTIVE_WATCH_INTERVAL', '15'))
STUCK_NO_PROGRESS = float(os.environ.get('ADAPTIVE_STUCK_NO_PROGRESS', '1800'))
ACTIVE_SILENT_ALERT = float(os.environ.get('ADAPTIVE_ACTIVE_SILENT_ALERT', '7200'))
MAX_RESTARTS_PER_HOUR = int(os.environ.get('ADAPTIVE_MAX_RESTARTS_PER_HOUR', '3'))
RESTART_COOLDOWN = float(os.environ.get('ADAPTIVE_RESTART_COOLDOWN', '120'))
MIN_FREE_GB = float(os.environ.get('ADAPTIVE_MIN_FREE_GB', '2'))

RUNNER_CTX = {
    'name': 'adaptive',
    'root': 'replication_runs/cdd_probbd_cached',
    'pid': SCHED_PID,
    'log': SCHED_LOG,
}


def now():
    return datetime.datetime.now().isoformat(timespec='seconds')


def result_sources():
    return [
        DATA / 'replication_runs/cdd_probbd_cached/task_results_full.jsonl',
        DATA / 'replication_runs/wdd_sfc_cached/task_results.jsonl',
    ]


def adaptive_active_workers():
    pids = []
    for rel in RUNS:
        pids.extend(old.find_procs(rel))
    return pids


def cleanup_task_cgroups():
    if not TASK_CGROUP_ROOT.is_dir():
        return
    for p in TASK_CGROUP_ROOT.iterdir():
        if not p.is_dir() or not p.name.startswith('t'):
            continue
        subprocess.run(
            ['sudo', '-n', 'bash', '-c',
             f'cg=/sys/fs/cgroup/exp.slice/tasks/{p.name}; '
             f'[ -d "$cg" ] || exit 0; '
             f'if [ -s "$cg/cgroup.procs" ]; then echo 1 > "$cg/cgroup.kill" 2>/dev/null || true; fi; '
             f'rmdir "$cg" 2>/dev/null || true'],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def cleanup_adaptive():
    for rel in RUNS:
        try:
            old.cleanup_root(rel)
        except Exception:
            pass
    cleanup_task_cgroups()


def stop_scheduler():
    pid = old.read_pid(SCHED_PID)
    if not old.pid_alive(pid):
        return
    try:
        os.kill(pid, signal.SIGTERM)
    except ProcessLookupError:
        return
    for _ in range(20):
        if not old.pid_alive(pid):
            return
        time.sleep(0.25)
    try:
        os.kill(pid, signal.SIGKILL)
    except ProcessLookupError:
        pass


def start_scheduler():
    r = subprocess.run(['bash', str(START)], cwd=str(DATA),
                       capture_output=True, text=True, timeout=120)
    newpid = old.read_pid(SCHED_PID)
    # start script backgrounds nohup; wait briefly for pid visibility
    for _ in range(20):
        if old.pid_alive(newpid):
            break
        time.sleep(0.25)
    return r.returncode, (r.stdout + r.stderr)[-2000:], newpid


def write_incident(kind, detail, extra=None):
    d = old.write_incident(RUNNER_CTX, kind, detail, extra)
    try:
        lines = []
        if TASK_CGROUP_ROOT.is_dir():
            for p in sorted(TASK_CGROUP_ROOT.iterdir()):
                if p.is_dir() and p.name.startswith('t'):
                    try:
                        cur = (p / 'memory.current').read_text().strip()
                        peak = (p / 'memory.peak').read_text().strip()
                        procs = (p / 'cgroup.procs').read_text().split()
                    except Exception:
                        cur = peak = '?'; procs = []
                    lines.append(f'{p.name}\tprocs={procs}\tcurrent={cur}\tpeak={peak}')
        (d / 'task_cgroups.txt').write_text('\n'.join(lines) + '\n')
    except Exception:
        pass
    return d


def main():
    INCIDENTS.mkdir(parents=True, exist_ok=True)
    old_pid = old.read_pid(WPID)
    if old_pid and old_pid != os.getpid() and old.pid_alive(old_pid):
        print(f'ADAPTIVE_WATCHDOG_ALREADY_RUNNING pid={old_pid}', flush=True)
        return 0
    WPID.write_text(str(os.getpid()) + '\n')
    print(f'ADAPTIVE_WATCHDOG_START pid={os.getpid()} interval={INTERVAL}', flush=True)

    sources = [{'path': p, 'offset': p.stat().st_size if p.exists() else 0}
               for p in result_sources()]
    state = {'started': now(), 'actions': []}
    STATE_FILE.write_text(json.dumps(state, indent=2))

    def save_state():
        STATE_FILE.write_text(json.dumps(state, indent=2))

    def note(action):
        action['ts'] = now()
        state['actions'].append(action)
        save_state()
        print('ADAPTIVE_WATCHDOG_ACTION', json.dumps(action, ensure_ascii=False), flush=True)

    fail_streak = 0
    last_progress = time.time()
    last_log_sig = None
    restarts = []
    sched_pid = old.read_pid(SCHED_PID)

    while True:
        time.sleep(INTERVAL)
        # Environment invariants
        try:
            part = Path('/sys/fs/cgroup/exp.slice/cpuset.cpus.partition').read_text().strip()
            eff = Path('/sys/fs/cgroup/exp.slice/cpuset.cpus.effective').read_text().strip()
            tasks_mem = 'memory' in (TASK_CGROUP_ROOT / 'cgroup.subtree_control').read_text().split()
        except Exception as e:
            part, eff, tasks_mem = 'missing', str(e), False
        free_gb = shutil.disk_usage(DATA).free / (1024 ** 3)
        if part != 'isolated' or eff != '8-15,24-31' or not tasks_mem:
            d = old.write_incident(RUNNER_CTX, 'cgroup',
                                   f'partition={part} effective={eff} tasks_memory={tasks_mem}')
            print(f'ADAPTIVE_WATCHDOG_EXIT reason=cgroup incident={d}', flush=True)
            return 2
        if free_gb < MIN_FREE_GB:
            d = old.write_incident(RUNNER_CTX, 'disk', f'free_gb={free_gb:.2f}')
            print(f'ADAPTIVE_WATCHDOG_EXIT reason=disk incident={d}', flush=True)
            return 2

        # Scheduler log progress
        if SCHED_LOG.exists():
            st = SCHED_LOG.stat()
            sig = (st.st_size, st.st_mtime_ns)
            if sig != last_log_sig:
                last_log_sig = sig
                last_progress = time.time()

        # Parse newly appended result records; detect repeated infra failures.
        progress_now = False
        for src in sources:
            p = src['path']
            try:
                if not p.exists():
                    continue
                size = p.stat().st_size
                if size < src['offset']:
                    src['offset'] = 0
                if size == src['offset']:
                    continue
                with open(p, 'rb') as f:
                    f.seek(src['offset'])
                    chunk = f.read().decode('utf-8', 'replace')
                complete = chunk.rsplit('\n', 1)[0] if '\n' in chunk else ''
                consumed = len(complete) + 1 if complete else 0
                if not complete:
                    continue
                for line in complete.splitlines():
                    try:
                        rec = json.loads(line)
                    except Exception:
                        continue
                    if str(rec.get('status', '')).startswith('skipped_existing'):
                        continue
                    ok = (rec.get('wrapper_rc') == 0 and
                          Path(rec.get('result_path') or
                               (str(Path(rec.get('out', '')) / 'result.json'))).exists())
                    if ok:
                        fail_streak = 0
                    else:
                        fail_streak += 1
                src['offset'] += len(complete.encode('utf-8')) + 1
                progress_now = True
            except Exception:
                pass
        if progress_now:
            last_progress = time.time()

        alive = old.pid_alive(sched_pid)
        done = False
        if SCHED_LOG.exists():
            done = 'SCHEDULER_DONE' in old.tail(SCHED_LOG, 5)
        if done and not alive:
            note({'event': 'all_done'})
            print('ADAPTIVE_WATCHDOG_EXIT reason=all_done', flush=True)
            return 0

        if alive and fail_streak >= 3:
            stop_scheduler()
            cleanup_adaptive()
            d = old.write_incident(RUNNER_CTX, 'repeated_failures',
                                   f'consecutive infra failures={fail_streak}')
            print(f'ADAPTIVE_WATCHDOG_EXIT reason=repeated_failures incident={d}', flush=True)
            return 2

        if not alive:
            nowts = time.time()
            restarts = [t for t in restarts if nowts - t < 3600]
            if len(restarts) >= MAX_RESTARTS_PER_HOUR:
                d = old.write_incident(RUNNER_CTX, 'scheduler_exit_budget',
                                       'restart budget exhausted')
                print(f'ADAPTIVE_WATCHDOG_EXIT reason=scheduler_exit_budget incident={d}', flush=True)
                return 2
            if restarts and nowts - restarts[-1] < RESTART_COOLDOWN:
                continue
            cleanup_adaptive()
            rc, out, newpid = start_scheduler()
            restarts.append(nowts)
            sched_pid = newpid
            last_progress = nowts
            last_log_sig = None
            fail_streak = 0
            for src in sources:
                src['offset'] = src['path'].stat().st_size if src['path'].exists() else 0
            note({'event': 'auto_restart', 'rc': rc, 'new_pid': newpid, 'start_out': out})
            if rc != 0 or not old.pid_alive(newpid):
                d = old.write_incident(RUNNER_CTX, 'auto_restart_failed',
                                       f'start rc={rc}', {'start_out': out})
                print(f'ADAPTIVE_WATCHDOG_EXIT reason=auto_restart_failed incident={d}', flush=True)
                return 2
            continue

        # Alive: progress / stuck checks
        workers = adaptive_active_workers()
        silent = time.time() - last_progress
        if not workers and silent >= STUCK_NO_PROGRESS:
            stop_scheduler()
            cleanup_adaptive()
            d = old.write_incident(RUNNER_CTX, 'scheduler_stuck',
                                   f'no progress {silent:.0f}s and no active workers')
            print(f'ADAPTIVE_WATCHDOG_EXIT reason=scheduler_stuck incident={d}', flush=True)
            return 2
        if workers and silent >= ACTIVE_SILENT_ALERT:
            d = old.write_incident(RUNNER_CTX, 'workers_silent',
                                   f'active_workers={len(workers)} silent={silent:.0f}s')
            print(f'ADAPTIVE_WATCHDOG_EXIT reason=workers_silent incident={d}', flush=True)
            return 2


if __name__ == '__main__':
    sys.exit(main())
