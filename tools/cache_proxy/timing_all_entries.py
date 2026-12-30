#!/usr/bin/env python3
"""All-entry warm-cache timing calibration on first CDD reduction success.

Phases per entry:
  plain : no cache wrapper, original predict.sh; measures T_plain
  cold  : cache server cold, populates per-key oracle miss times
  warm  : cache server warm, should be all hits; measures T_warm and hit calls
Then:
  T_est = T_warm - sum(full hit call walls) + sum(stored oracle miss walls)
and reports T_est vs T_plain for every entry.
"""
import argparse
import concurrent.futures
import hashlib
import importlib.util
import json
import os
import queue
import shutil
import signal
import statistics
import subprocess
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
SERVER = HERE / 'server.py'
CLIENT = HERE / 'client.sh'
ADAPTER = HERE.parent / 'adapters_wdd' / 'run_adapter.py'
from serial_predict import make_serial_entry


def load_adapter():
    spec = importlib.util.spec_from_file_location('adapter_wdd', ADAPTER)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def start_pool(entry, run_dir, cpus, cpuset=None, cgroup_parent=None):
    image = (entry.get('meta') or {}).get('image')
    if not image:
        return None
    pool_dir = run_dir / '.pool'
    if pool_dir.exists():
        shutil.rmtree(pool_dir, ignore_errors=True)
    pool_dir.mkdir(parents=True, exist_ok=True)
    os.chmod(pool_dir, 0o700)
    key = hashlib.sha256(str(run_dir.resolve()).encode()).hexdigest()[:12]
    name = f'timing-pool-{entry["entry_id"]}-{key}'
    subprocess.run(['docker', 'rm', '-f', name], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    state = run_dir / '.pool.state'
    state.write_text(name + '\n')
    cmd = [
        'docker', 'run', '-d', '--name', name, '--init', '--network', 'none',
        '--cap-drop', 'ALL', '--security-opt', 'seccomp=unconfined',
        '--security-opt', 'no-new-privileges',
        '--user', f'{os.getuid()}:{os.getgid()}',
        '--volume', f'{pool_dir}:/results:rw', '--workdir', '/results',
        '--entrypoint', '/bin/bash', image,
        '--noprofile', '--norc', '-c', 'exec sleep 86400',
    ]
    if cpus and float(cpus) > 0:
        cmd[2:2] = ['--cpus', str(cpus)]
    if cpuset:
        cmd[2:2] = ['--cpuset-cpus', str(cpuset)]
    if cgroup_parent:
        cmd[2:2] = ['--cgroup-parent', str(cgroup_parent)]
    p = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, errors='replace')
    if p.returncode != 0:
        return None
    return {'name': name, 'state': str(state), 'dir': str(pool_dir)}


def stop_pool(info):
    if info:
        subprocess.run(['docker', 'rm', '-f', info['name']], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--dataset-root', default=os.path.join(os.environ.get('DATASET_ROOT', os.path.expanduser('~/program-reduction-dataset')), 'datasets'))
    ap.add_argument('--state-root', default='/tmp/cache_proxy_timing_runs')
    ap.add_argument('--db', default='/tmp/cache_proxy_timing.sqlite')
    ap.add_argument('--plain-events', default='/tmp/cache_proxy_timing_plain.jsonl')
    ap.add_argument('--cold-events', default='/tmp/cache_proxy_timing_cold_events.jsonl')
    ap.add_argument('--warm-events', default='/tmp/cache_proxy_timing_warm_events.jsonl')
    ap.add_argument('--report', default='/tmp/cache_proxy_timing.json')
    ap.add_argument('--workers', type=int, default=1)
    ap.add_argument('--oracle-cpus', default='1',
                    help='CPU quota for each oracle pool container; 0 means unlimited')
    ap.add_argument('--oracle-cpuset', default='',
                    help="cpuset for oracle pool containers, or 'auto' to pin each concurrent worker to its own core (0..workers-1)")
    ap.add_argument('--reducer-cpuset', default='',
                    help="cpuset for the reducer process, or 'auto' to pin each concurrent reducer to its own core (workers..2*workers-1)")
    ap.add_argument('--server-cpuset', default='',
                    help='cpuset for the cache lookup/store server process')
    ap.add_argument('--oracle-cpuset-base', type=int, default=0,
                    help='first CPU number used by --oracle-cpuset auto')
    ap.add_argument('--oracle-cgroup-parent', default=os.environ.get('PREDICT_CGROUP_PARENT', ''),
                    help='docker --cgroup-parent for oracle pool containers (e.g. oracle.slice)')
    ap.add_argument('--serial-oracle', choices=['auto', 'on', 'off'], default='auto',
                    help='use a serialized oracle copy; auto means on when --oracle-cpus=1')
    ap.add_argument('--entry-timeout', type=int, default=120)
    ap.add_argument('--call-timeout', type=int, default=90)
    ap.add_argument('--only', default='')
    a = ap.parse_args()
    root = Path(a.dataset_root).expanduser().resolve()
    state_root = Path(a.state_root).expanduser().resolve()
    state_root.mkdir(parents=True, exist_ok=True)
    adapter = load_adapter()
    core_slots = None
    if a.oracle_cpuset == 'auto':
        core_slots = queue.Queue()
        for i in range(max(1, a.workers)):
            core_slots.put(str(a.oracle_cpuset_base + i))
    serial_mode = (a.serial_oracle == 'on' or
                   (a.serial_oracle == 'auto' and str(a.oracle_cpus) == '1'))
    cdd_tool = adapter.CDD_TOOL
    antlr = adapter.ANTLR49
    port_file = Path(a.db + f'.port.{os.getpid()}')
    for f in [a.db, a.db + '-wal', a.db + '-shm', a.cold_events, a.warm_events, a.report, port_file]:
        try:
            Path(f).unlink()
        except FileNotFoundError:
            pass

    metas = sorted(root.glob('*/*/metadata.json'))
    if a.only:
        want = set(a.only.split(','))
        metas = [m for m in metas if m.parent.name in want]

    def _one(mp, phase, slot):
        entry_src = mp.parent
        entry_path = entry_src
        pool_info = None
        try:
            if serial_mode:
                serial_root = state_root / 'serial_entries'
                serial_root.mkdir(parents=True, exist_ok=True)
                entry_path = serial_root / entry_src.name
                if not entry_path.exists():
                    make_serial_entry(entry_src, entry_path)
            entry = adapter.read_entry(entry_path)
            target = Path(entry['reduction_targets'][0])
            inp_dir = entry_path / ((entry['meta'].get('input') or {}).get('directory') or 'input')
            orig_inp = entry_src / ((entry['meta'].get('input') or {}).get('directory') or 'input')
            target_rel = target.relative_to(orig_inp).as_posix()
            grammar = adapter.select_grammar(entry)
            run_dir = state_root / phase / entry_path.name
            if run_dir.exists():
                shutil.rmtree(run_dir)
            work = run_dir / 'work'; work.mkdir(parents=True)
            out = run_dir / 'out'; out.mkdir()
            cpuset = None
            if a.oracle_cpuset:
                cpuset = slot if a.oracle_cpuset == 'auto' else a.oracle_cpuset
            pool_info = start_pool(entry, run_dir, a.oracle_cpus, cpuset, a.oracle_cgroup_parent or None)
            seed = work / target.name
            shutil.copy2(target, seed)
            orig_size = target.stat().st_size
            save = run_dir / ('first_reduced' + (target.suffix or '.txt'))
            marker = run_dir / 'STOP'
            wrapper = run_dir / 'oracle_wrapper.sh'
            cache_call = ''
            if phase == 'plain':
                call = f'{json.dumps(str(entry["real_predict"]))} "$OVERLAY"'
                oracle_block = f'''now_ns() {{
  local t=$EPOCHREALTIME
  local s=${{t%.*}}
  local f=${{t#*.}}
  NOW_NS=$(( 10#$s * 1000000000 + 10#$f * 1000 ))
}}
now_ns; __T0=$NOW_NS
{call} >/dev/null 2>&1
RC=$?
now_ns; printf '%s\\n' $((NOW_NS - __T0)) >> {json.dumps(str(run_dir / 'plain_oracle_times.log'))}'''
            else:
                cache_call = f"__CACHE_LOG={json.dumps(str(run_dir / 'calls.log'))}"
                call = (f'CACHE_ENTRY={json.dumps(str(entry_path))} '
                        f'CACHE_REAL_PREDICT={json.dumps(str(entry["real_predict"]))} '
                        f'CACHE_CALL_LOG="$__CACHE_LOG" {json.dumps(str(CLIENT))} "$OVERLAY"')
                oracle_block = f'''__CACHE_LOG=""
{cache_call}
{call} >/dev/null 2>&1
RC=$?'''
            wrapper.write_text(f'''#!/usr/bin/env bash
set -u
CAND="$1"
SIZE=$(stat -c%s "$CAND" 2>/dev/null || echo 0)
printf '%s\\n' "$SIZE" >> {json.dumps(str(run_dir / 'candidate_sizes.log'))}
sha256sum "$CAND" | cut -d' ' -f1 >> {json.dumps(str(run_dir / 'candidate_hashes.log'))}
OVERLAY=$(mktemp -d "{work}/overlay.XXXXXX")
mkdir -p "$OVERLAY/$(dirname {json.dumps(target_rel)})"
cp -f "$CAND" "$OVERLAY/{target_rel}"
{oracle_block}
rm -rf "$OVERLAY"
if [ "$RC" -eq 0 ] && [ "$SIZE" -lt {orig_size} ]; then
  cp -f "$CAND" {json.dumps(str(save))}
  printf '%s %s %s\\n' "$RC" "$SIZE" "$(date +%s%N)" > {json.dumps(str(marker))}
  kill -TERM 0
fi
exit "$RC"
''')
            wrapper.chmod(0o755)
            cmd = [
                str(cdd_tool), '-i', seed.name, '-o', str(out),
                '--test', str(wrapper),
                '--grammar', *[str(g) for g in grammar['files']],
                '--start', grammar['start'], '--dd', 'cdd',
                '--antlr', str(antlr), '--cache', 'none',
                '--build-hidden-tokens', '--sys-recursion-limit', '10000000',
            ]
            if grammar.get('parser'):
                cmd += ['--parser', grammar['parser']]
            env = os.environ.copy()
            env.update({
                'CACHE_HOST': '127.0.0.1', 'CACHE_PORT': os.environ.get('CACHE_PORT', '0'), 'CACHE_FAIL_POLICY': 'closed', 'CACHE_TIMEOUT': '10',
                'CACHE_CLIENT_ERROR_LOG': str(run_dir / 'cache_errors.log'),
                'PREDICT_TIMEOUT': str(a.call_timeout),
            })
            if pool_info:
                env['PREDICT_POOL_STATE'] = pool_info['state']
                env['PREDICT_POOL_DIR'] = pool_info['dir']
            t0 = time.time()
            run_cmd = cmd
            if a.reducer_cpuset:
                rcpuset = (str(a.workers + (int(slot) - a.oracle_cpuset_base))
                           if a.reducer_cpuset == 'auto' and slot is not None else a.reducer_cpuset)
                run_cmd = ['taskset', '-c', rcpuset] + cmd
            p = subprocess.run(run_cmd, cwd=str(work), env=env,
                               stdout=open(run_dir / 'reducer.stdout', 'w'),
                               stderr=open(run_dir / 'reducer.stderr', 'w'),
                               timeout=a.entry_timeout, start_new_session=True)
            elapsed = round(time.time() - t0, 3)
            rec = {'entry': entry_path.name, 'phase': phase, 'elapsed_s': elapsed,
                   'rc': p.returncode, 'first_success': marker.is_file(),
                   'orig_bytes': orig_size, 'run_dir': str(run_dir)}
            if marker.is_file():
                parts = marker.read_text().split()
                rec['reduced_bytes'] = int(parts[1])
                rec['reduced_sha'] = hashlib.sha256(save.read_bytes()).hexdigest()[:16]
            else:
                rec['ok'] = False
            stop_pool(pool_info); pool_info = None
            return rec
        except subprocess.TimeoutExpired:
            stop_pool(pool_info)
            return {'entry': entry_path.name, 'phase': phase, 'elapsed_s': a.entry_timeout,
                    'ok': False, 'error': 'timeout'}
        except Exception as e:
            stop_pool(pool_info)
            return {'entry': entry_path.name, 'phase': phase, 'ok': False, 'error': repr(e)}

    def one(mp, phase):
        slot = None
        if core_slots is not None:
            slot = core_slots.get()
        try:
            return _one(mp, phase, slot)
        finally:
            if slot is not None:
                core_slots.put(slot)

    def run_phase(phase, events):
        if phase == 'plain':
            results = []
            with concurrent.futures.ThreadPoolExecutor(max_workers=a.workers) as ex:
                for r in ex.map(lambda m: one(m, phase), metas):
                    results.append(r)
                    print(json.dumps(r), flush=True)
            return results
        port = None
        srv_cmd = [sys.executable, str(SERVER), '--db', a.db,
                   '--mode', 'cold' if phase == 'cold' else 'warm',
                   '--port', '0', '--port-file', str(port_file), '--events', events]
        if a.server_cpuset:
            srv_cmd = ['taskset', '-c', a.server_cpuset] + srv_cmd
        srv = subprocess.Popen(
            srv_cmd,
            stdout=subprocess.DEVNULL, stderr=subprocess.STDOUT,
        )
        try:
            for _ in range(200):
                if port_file.is_file():
                    try:
                        port = int(port_file.read_text().strip()); break
                    except ValueError:
                        pass
                if srv.poll() is not None:
                    break
                time.sleep(0.025)
            if not port:
                raise SystemExit(f'server failed phase {phase}')
            # store port for workers
            run_phase.port = port
            results = []
            with concurrent.futures.ThreadPoolExecutor(max_workers=a.workers) as ex:
                for r in ex.map(lambda m: one(m, phase), metas):
                    results.append(r)
                    print(json.dumps(r), flush=True)
            return results
        finally:
            if srv.poll() is None:
                srv.send_signal(signal.SIGTERM)
                try:
                    srv.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    srv.kill(); srv.wait()
            try:
                port_file.unlink()
            except FileNotFoundError:
                pass

    # patch one() to read run_phase.port dynamically
    original_port = None
    # We passed str(port) inside one(); make port a module-level closure value
    # by redefining one through a mutable holder.
    holder = {'port': None}
    _old_one = one
    def one_with_port(mp, phase):
        # Replace the closure's port reference by temporarily injecting into env.
        os.environ['CACHE_PORT'] = str(holder['port']) if holder['port'] else ''
        return _old_one(mp, phase)
    # Simpler: monkeypatch by setting environment in one? Re-define here is messy;
    # use a tiny wrapper to set a global before call (workers read env only for subprocess,
    # but one() copies os.environ, so setting CACHE_PORT works if holder updates).
    # The original one() uses CACHE_PORT from os.environ; we set it in run_phase.
    results_by_phase = {}
    plain = run_phase('plain', a.plain_events)
    results_by_phase['plain'] = plain
    # cold
    holder['port'] = None
    # rewrite run_phase behavior: it sets run_phase.port but one() uses os.environ;
    # set CACHE_PORT in the main process before spawning workers.
    # (Workers are threads and inherit os.environ at subprocess creation.)
    def run_cache_phase(phase, events):
        port = None
        srv_cmd = [sys.executable, str(SERVER), '--db', a.db,
                   '--mode', 'cold' if phase == 'cold' else 'warm',
                   '--port', '0', '--port-file', str(port_file), '--events', events]
        if a.server_cpuset:
            srv_cmd = ['taskset', '-c', a.server_cpuset] + srv_cmd
        srv = subprocess.Popen(
            srv_cmd,
            stdout=subprocess.DEVNULL, stderr=subprocess.STDOUT,
        )
        try:
            for _ in range(200):
                if port_file.is_file():
                    try:
                        port = int(port_file.read_text().strip()); break
                    except ValueError:
                        pass
                if srv.poll() is not None:
                    break
                time.sleep(0.025)
            if not port:
                raise SystemExit(f'server failed phase {phase}')
            os.environ['CACHE_PORT'] = str(port)
            results = []
            with concurrent.futures.ThreadPoolExecutor(max_workers=a.workers) as ex:
                for r in ex.map(lambda m: one(m, phase), metas):
                    results.append(r)
                    print(json.dumps(r), flush=True)
            return results
        finally:
            if srv.poll() is None:
                srv.send_signal(signal.SIGTERM)
                try:
                    srv.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    srv.kill(); srv.wait()
            try:
                port_file.unlink()
            except FileNotFoundError:
                pass

    cold = run_cache_phase('cold', a.cold_events)
    warm = run_cache_phase('warm', a.warm_events)
    results_by_phase['cold'] = cold
    results_by_phase['warm'] = warm

    # summarize
    warm_ev = [json.loads(l) for l in open(a.warm_events)] if os.path.exists(a.warm_events) else []
    by_entry = {}
    for phase in ['plain', 'cold', 'warm']:
        for r in results_by_phase[phase]:
            if phase == 'plain':
                by_entry.setdefault(r['entry'], {})['plain'] = r
            else:
                by_entry.setdefault(r['entry'], {})[phase] = r
    summary = []
    for entry, r in sorted(by_entry.items()):
        p = r.get('plain') or {}
        w = r.get('warm') or {}
        row = {'entry': entry, 'plain_s': p.get('elapsed_s'), 'warm_s': w.get('elapsed_s'),
               'plain_ok': p.get('first_success', False), 'warm_ok': w.get('first_success', False)}
        if p.get('run_dir'):
            plog = Path(p['run_dir']) / 'plain_oracle_times.log'
            if plog.is_file():
                vals = [int(x) for x in plog.read_text().split() if x.strip()]
                row['plain_oracle_calls'] = len(vals)
                row['plain_oracle_sum_s'] = round(sum(vals) / 1e9, 3)
        if w.get('run_dir'):
            call_log = Path(w['run_dir']) / 'calls.log'
            if call_log.is_file():
                rows = [l.strip().split('\t') for l in call_log.read_text().splitlines() if l.strip()]
                hit_sum = sum(int(b) - int(a) for a, b, c in rows) / 1e9
                row['hit_calls'] = len(rows)
                row['hit_sum_s'] = round(hit_sum, 3)
                ev = [e for e in warm_ev if e.get('entry_id') == entry and e.get('event') == 'hit']
                stored = sum(e.get('stored_miss_ns', 0) for e in ev) / 1e9
                row['stored_sum_s'] = round(stored, 3)
                row['hits_logged'] = len(ev)
                if row.get('plain_oracle_sum_s') is not None and row['stored_sum_s'] is not None:
                    err = row['stored_sum_s'] - row['plain_oracle_sum_s']
                    row['oracle_err_s'] = round(err, 3)
                    row['oracle_err_pct'] = round(100 * err / row['plain_oracle_sum_s'], 3) if row['plain_oracle_sum_s'] else None
                if row['plain_s'] is not None and w.get('elapsed_s') is not None:
                    est = w['elapsed_s'] - hit_sum + stored
                    row['est_s'] = round(est, 3)
                    row['err_s'] = round(est - p['elapsed_s'], 3)
                    row['err_pct'] = round(100 * (est - p['elapsed_s']) / p['elapsed_s'], 3) if p['elapsed_s'] else None
        summary.append(row)
        print(json.dumps(row), flush=True)
    oerrors = [abs(x['oracle_err_pct']) for x in summary if x.get('oracle_err_pct') is not None]
    errors = [abs(x['err_pct']) for x in summary if x.get('err_pct') is not None]
    report = {'entries': len(summary), 'results': summary,
              'oracle_error_pct_median': round(statistics.median(oerrors), 4) if oerrors else None,
              'oracle_error_pct_max': round(max(oerrors), 4) if oerrors else None,
              'total_error_pct_median': round(statistics.median(errors), 4) if errors else None,
              'total_error_pct_max': round(max(errors), 4) if errors else None}
    Path(a.report).write_text(json.dumps(report, indent=2, ensure_ascii=False))
    print('SUMMARY', {k: report[k] for k in ['entries', 'oracle_error_pct_median', 'oracle_error_pct_max']})
    return 0


if __name__ == '__main__':
    sys.exit(main())
