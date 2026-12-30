#!/usr/bin/env python3
"""Event-driven supervisor for the cached replication runners.

Not a cron/systemd timer: this is one resident process that watches the runner
PIDs and log/result files.  It auto-restarts a runner only for a clear
infrastructure failure (runner exited abnormally and restart budget remains).
For systemic or ambiguous failures it stops the affected children, writes an
incident bundle with evidence, and exits so the supervisor journal
notification wakes the operator to analyse and decide the restart.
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

DATA = Path(__file__).resolve().parent.parent
TASKS = DATA / 'replication_tasks'
START = TASKS / 'start_cached_experiments.sh'
INCIDENTS = TASKS / 'incidents'
STATE_FILE = TASKS / 'watchdog_state.json'

INTERVAL = float(os.environ.get('WATCH_INTERVAL', '15'))
STUCK_NO_PROGRESS = float(os.environ.get('STUCK_NO_PROGRESS', '1800'))
ACTIVE_SILENT_ALERT = float(os.environ.get('ACTIVE_SILENT_ALERT', '7200'))
MAX_RESTARTS_PER_HOUR = int(os.environ.get('MAX_RESTARTS_PER_HOUR', '3'))
RESTART_COOLDOWN = float(os.environ.get('RESTART_COOLDOWN', '120'))
MIN_FREE_GB = float(os.environ.get('MIN_FREE_GB', '2'))

RUNNERS = [
    {
        'name': 'cdd_probbd',
        'root': 'replication_runs/cdd_probbd_cached',
        'pid': TASKS / 'cdd_probbd_cached_runner.pid',
        'log': TASKS / 'cdd_probbd_cached_runner.log',
        'results': DATA / 'replication_runs/cdd_probbd_cached/task_results_full.jsonl',
    },
    {
        'name': 'wdd_sfc',
        'root': 'replication_runs/wdd_sfc_cached',
        'pid': TASKS / 'wdd_sfc_cached_runner.pid',
        'log': TASKS / 'wdd_sfc_cached_runner.log',
        'results': DATA / 'replication_runs/wdd_sfc_cached/task_results.jsonl',
    },
]


def now():
    return datetime.datetime.now().isoformat(timespec='seconds')


def pid_alive(pid):
    if not pid or pid <= 0:
        return False
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True


def read_pid(path):
    try:
        return int(path.read_text().strip())
    except Exception:
        return None


def tail(path, n=80):
    try:
        lines = path.read_text(errors='replace').splitlines()
        return '\n'.join(lines[-n:])
    except Exception as e:
        return f'<cannot read {path}: {e}>'


def find_procs(marker, exclude=()):
    pids = []
    me = os.getpid()
    for p in Path('/proc').glob('[0-9]*/cmdline'):
        try:
            pid = int(p.parent.name)
            if pid in exclude or pid == me:
                continue
            cmd = p.read_bytes().decode('utf-8', 'replace')
            if marker in cmd:
                pids.append((pid, cmd.replace('\x00', ' ')[:300]))
        except Exception:
            continue
    return pids


def kill_marker(marker, exclude=()):
    procs = find_procs(marker, exclude=exclude)
    for pid, _ in procs:
        try:
            os.kill(pid, signal.SIGTERM)
        except ProcessLookupError:
            pass
    if procs:
        time.sleep(1.5)
    for pid, _ in procs:
        try:
            os.kill(pid, signal.SIGKILL)
        except ProcessLookupError:
            pass


def cleanup_root(root_rel):
    root = DATA / root_rel
    # kill orphan adapters/reducers/cache servers belonging to this root
    kill_marker(root_rel)
    # remove pool containers named by the task pool state files
    for sf in root.rglob('.pool.state'):
        for name in sf.read_text(errors='replace').splitlines():
            name = name.strip()
            if name.startswith(('cdd-pool-', 'wdd-pool-', 'predict-pool-')):
                subprocess.run(['docker', 'rm', '-f', name],
                               stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def write_incident(runner, kind, detail, extra=None):
    INCIDENTS.mkdir(parents=True, exist_ok=True)
    stamp = datetime.datetime.now().strftime('%Y%m%d_%H%M%S')
    d = INCIDENTS / f'{stamp}_{runner["name"]}_{kind}'
    d.mkdir(parents=True, exist_ok=True)
    pid = read_pid(runner['pid'])
    info = {
        'ts': now(), 'runner': runner['name'], 'kind': kind, 'detail': detail,
        'pid': pid, 'pid_alive': pid_alive(pid),
        'runner_log_tail': tail(runner['log'], 120),
        'extra': extra or {},
    }
    (d / 'incident.json').write_text(json.dumps(info, ensure_ascii=False, indent=2))
    (d / 'ps.txt').write_text(subprocess.run(
        ['ps', '-eo', 'pid,ppid,psr,stat,etime,args'], capture_output=True, text=True).stdout)
    (d / 'docker.txt').write_text(subprocess.run(
        ['docker', 'ps', '-a', '--format', '{{.Names}}\t{{.Status}}'], capture_output=True, text=True).stdout)
    (d / 'cgroup.txt').write_text(
        'exp.slice partition: ' + (Path('/sys/fs/cgroup/exp.slice/cpuset.cpus.partition').read_text().strip()
                                    if Path('/sys/fs/cgroup/exp.slice/cpuset.cpus.partition').exists() else 'missing') +
        '\nexp.slice effective: ' + (Path('/sys/fs/cgroup/exp.slice/cpuset.cpus.effective').read_text().strip()
                                     if Path('/sys/fs/cgroup/exp.slice/cpuset.cpus.effective').exists() else 'missing') +
        '\nroot effective: ' + (Path('/sys/fs/cgroup/cpuset.cpus.effective').read_text().strip()
                                if Path('/sys/fs/cgroup/cpuset.cpus.effective').exists() else 'missing') + '\n')
    (d / 'disk.txt').write_text(subprocess.run(['df', '-h', str(DATA)], capture_output=True, text=True).stdout)
    # adapter errors of currently non-ok task dirs
    errs = []
    for f in (DATA / runner['root']).rglob('adapter.stderr'):
        try:
            if f.stat().st_size > 200:
                errs.append(f'### {f}\n' + tail(f, 30))
        except Exception:
            pass
        if len(errs) >= 10:
            break
    (d / 'adapter_errors.txt').write_text('\n'.join(errs))
    return d


def start_runners():
    r = subprocess.run(['bash', str(START)], cwd=str(DATA), capture_output=True, text=True, timeout=120)
    return r.returncode, (r.stdout + r.stderr)[-2000:]


def main():
    INCIDENTS.mkdir(parents=True, exist_ok=True)
    # one watcher only
    wpid = TASKS / 'watchdog.pid'
    old = read_pid(wpid)
    if old and old != os.getpid() and pid_alive(old):
        print(f'WATCHDOG_ALREADY_RUNNING pid={old}', flush=True)
        return
    wpid.write_text(str(os.getpid()) + '\n')
    print(f'WATCHDOG_START pid={os.getpid()} interval={INTERVAL}', flush=True)

    for r in RUNNERS:
        r['pid_value'] = read_pid(r['pid'])
        r['last_progress'] = time.time()
        r['log_sig'] = None
        r['res_offset'] = r['results'].stat().st_size if r['results'].exists() else 0
        r['fail_streak'] = 0
        r['restarts'] = []
    state = {'started': now(), 'actions': []}
    STATE_FILE.write_text(json.dumps(state, indent=2))

    def save_state():
        STATE_FILE.write_text(json.dumps(state, indent=2))

    def note(action):
        action['ts'] = now()
        state['actions'].append(action)
        save_state()
        print('WATCHDOG_ACTION', json.dumps(action, ensure_ascii=False), flush=True)

    while True:
        time.sleep(INTERVAL)
        # environment invariants
        try:
            part = Path('/sys/fs/cgroup/exp.slice/cpuset.cpus.partition').read_text().strip()
            eff = Path('/sys/fs/cgroup/exp.slice/cpuset.cpus.effective').read_text().strip()
        except Exception as e:
            part, eff = 'missing', str(e)
        free_gb = shutil.disk_usage(DATA).free / (1024 ** 3)
        if part != 'isolated' or eff != '8-15,24-31':
            d = write_incident(RUNNERS[0], 'cgroup', f'exp.slice partition={part} effective={eff}')
            print(f'WATCHDOG_EXIT reason=cgroup incident={d}', flush=True)
            return 2
        if free_gb < MIN_FREE_GB:
            d = write_incident(RUNNERS[0], 'disk', f'free_gb={free_gb:.2f}')
            print(f'WATCHDOG_EXIT reason=disk incident={d}', flush=True)
            return 2

        all_done = True
        for r in RUNNERS:
            log = r['log']
            res = r['results']
            sig = None
            if log.exists():
                st = log.stat()
                sig = (st.st_size, st.st_mtime_ns)
                if r['log_sig'] != sig:
                    r['last_progress'] = time.time()
                    r['log_sig'] = sig
            # new result records: look for infrastructure failures
            try:
                if res.exists():
                    size = res.stat().st_size
                    if size >= r['res_offset']:
                        with open(res, 'rb') as f:
                            f.seek(r['res_offset'])
                            chunk = f.read().decode('utf-8', 'replace')
                        if chunk and chunk.endswith('\n'):
                            for line in chunk.splitlines():
                                try:
                                    rec = json.loads(line)
                                except Exception:
                                    continue
                                if str(rec.get('status', '')).startswith('skipped_existing'):
                                    continue
                                ok = rec.get('wrapper_rc') == 0 and \
                                    Path(rec.get('result_path') or (str(Path(rec.get('out', '')) / 'result.json'))).exists()
                                if ok:
                                    r['fail_streak'] = 0
                                else:
                                    r['fail_streak'] += 1
                            r['res_offset'] = size
                            r['last_progress'] = time.time()
            except Exception:
                pass
            pid = r['pid_value']
            alive = pid_alive(pid)
            done = ('DONE counts=' in tail(log, 5)) if log.exists() else False
            if done and not alive:
                continue
            all_done = False
            if alive and r['fail_streak'] >= 3:
                try:
                    os.kill(pid, signal.SIGTERM)
                except ProcessLookupError:
                    pass
                cleanup_root(r['root'])
                d = write_incident(r, 'repeated_failures', f'consecutive infra failures={r["fail_streak"]}')
                print(f'WATCHDOG_EXIT reason=repeated_failures runner={r["name"]} incident={d}', flush=True)
                return 2
            if not alive:
                # runner exited without DONE: infrastructure failure, restart with budget
                nowts = time.time()
                r['restarts'] = [t for t in r['restarts'] if nowts - t < 3600]
                if len(r['restarts']) >= MAX_RESTARTS_PER_HOUR:
                    d = write_incident(r, 'runner_exit_budget', 'restart budget exhausted')
                    print(f'WATCHDOG_EXIT reason=runner_exit_budget runner={r["name"]} incident={d}', flush=True)
                    return 2
                cleanup_root(r['root'])
                rc, out = start_runners()
                newpid = read_pid(r['pid'])
                r['pid_value'] = newpid
                r['restarts'].append(nowts)
                r['last_progress'] = nowts
                r['fail_streak'] = 0
                r['res_offset'] = res.stat().st_size if res.exists() else 0
                r['log_sig'] = None
                note({'event': 'auto_restart', 'runner': r['name'], 'rc': rc,
                      'new_pid': newpid, 'start_out': out})
                if rc != 0 or not pid_alive(newpid):
                    d = write_incident(r, 'auto_restart_failed', f'start rc={rc}', {'start_out': out})
                    print(f'WATCHDOG_EXIT reason=auto_restart_failed runner={r["name"]} incident={d}', flush=True)
                    return 2
                continue
            # alive: progress/stuck checks
            procs = find_procs(r['root'], exclude=(pid,))
            silent = time.time() - r['last_progress']
            if not procs and silent >= STUCK_NO_PROGRESS:
                try:
                    os.kill(pid, signal.SIGTERM)
                except ProcessLookupError:
                    pass
                cleanup_root(r['root'])
                d = write_incident(r, 'runner_stuck', f'no progress {silent:.0f}s and no active workers')
                print(f'WATCHDOG_EXIT reason=runner_stuck runner={r["name"]} incident={d}', flush=True)
                return 2
            if procs and silent >= ACTIVE_SILENT_ALERT:
                d = write_incident(r, 'workers_silent', f'active_workers={len(procs)} silent={silent:.0f}s')
                print(f'WATCHDOG_EXIT reason=workers_silent runner={r["name"]} incident={d}', flush=True)
                return 2
        if all_done:
            note({'event': 'all_done'})
            print('WATCHDOG_EXIT reason=all_done', flush=True)
            return 0


if __name__ == '__main__':
    sys.exit(main())
