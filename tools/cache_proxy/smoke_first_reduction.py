#!/usr/bin/env python3
"""CDD first-reduction-success smoke test for all dataset entries.

For each entry, pick the first reduction target, materialise the full input
tree overlay in the oracle wrapper, run CDD (picireny --dd cdd) through the
external cache client, and stop the reducer the first time the oracle accepts
a strictly smaller candidate.  Record time to first success, then verify one
cache hit on the saved reduced candidate.
"""
import argparse
import concurrent.futures
import importlib.util
import json
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import hashlib
from pathlib import Path

HERE = Path(__file__).resolve().parent
SERVER = HERE / 'server.py'
CLIENT = HERE / 'client.sh'
ADAPTER = HERE.parent / 'adapters_wdd' / 'run_adapter.py'


def load_adapter():
    spec = importlib.util.spec_from_file_location('adapter_wdd', ADAPTER)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def start_pool(entry, entry_path, run_dir, cpus, cpuset=None):
    meta = entry.get('meta') or {}
    image = meta.get('image')
    if not image:
        return None
    pool_dir = run_dir / '.pool'
    if pool_dir.exists():
        shutil.rmtree(pool_dir, ignore_errors=True)
    pool_dir.mkdir(parents=True, exist_ok=True)
    os.chmod(pool_dir, 0o700)
    key = hashlib.sha256(str(run_dir.resolve()).encode()).hexdigest()[:12]
    name = f'cache-smoke-pool-{entry["entry_id"]}-{key}'
    subprocess.run(['docker', 'rm', '-f', name], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    state = run_dir / '.pool.state'
    state.write_text(name + '\n')
    cmd = [
        'docker', 'run', '-d', '--name', name, '--init',
        '--network', 'none', '--cap-drop', 'ALL',
        '--security-opt', 'seccomp=unconfined',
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
    ap.add_argument('--db', default='/tmp/cache_proxy_first_reduction.sqlite')
    ap.add_argument('--events', default='/tmp/cache_proxy_first_reduction_events.jsonl')
    ap.add_argument('--state-root', default='/tmp/cache_proxy_first_reduction_runs')
    ap.add_argument('--report', default='/tmp/cache_proxy_first_reduction.json')
    ap.add_argument('--workers', type=int, default=4)
    ap.add_argument('--oracle-cpus', default='1')
    ap.add_argument('--oracle-cpuset', default='')
    ap.add_argument('--entry-timeout', type=int, default=90)
    ap.add_argument('--call-timeout', type=int, default=90)
    ap.add_argument('--only', default='')
    a = ap.parse_args()
    root = Path(a.dataset_root).expanduser().resolve()
    state_root = Path(a.state_root).expanduser().resolve()
    state_root.mkdir(parents=True, exist_ok=True)
    for p in [Path(a.db), Path(a.db + '-wal'), Path(a.db + '-shm'), Path(a.events)]:
        try:
            p.unlink()
        except FileNotFoundError:
            pass
    adapter = load_adapter()
    cdd_tool = adapter.CDD_TOOL
    antlr = adapter.ANTLR49

    port_file = Path(a.db + f'.port.{os.getpid()}')
    server = subprocess.Popen(
        [sys.executable, str(SERVER), '--db', a.db, '--mode', 'cold',
         '--port', '0', '--port-file', str(port_file), '--events', a.events],
        stdout=subprocess.DEVNULL, stderr=subprocess.STDOUT,
    )
    try:
        port = None
        for _ in range(200):
            if port_file.is_file():
                try:
                    port = int(port_file.read_text().strip()); break
                except ValueError:
                    pass
            if server.poll() is not None:
                break
            time.sleep(0.025)
        if not port:
            raise SystemExit(f'cache server failed to start (rc={server.poll()})')

        metas = sorted(root.glob('*/*/metadata.json'))
        if a.only:
            want = set(a.only.split(','))
            metas = [m for m in metas if m.parent.name in want]

        def one(mp):
            entry_path = mp.parent
            pool_info = None
            try:
                entry = adapter.read_entry(entry_path)
                target = Path(entry['reduction_targets'][0])
                inp_dir = entry_path / ((entry['meta'].get('input') or {}).get('directory') or 'input')
                target_rel = target.relative_to(inp_dir).as_posix()
                grammar = adapter.select_grammar(entry)
                run_dir = state_root / entry_path.name
                if run_dir.exists():
                    shutil.rmtree(run_dir)
                work = run_dir / 'work'; work.mkdir(parents=True)
                out = run_dir / 'out'; out.mkdir()
                pool_info = start_pool(entry, entry_path, run_dir, a.oracle_cpus, a.oracle_cpuset or None)
                seed = work / target.name
                shutil.copy2(target, seed)
                orig_size = target.stat().st_size
                save = run_dir / ('first_reduced' + (target.suffix or '.txt'))
                marker = run_dir / 'STOP'
                wrapper = run_dir / 'oracle_wrapper.sh'
                wrapper.write_text(f'''#!/usr/bin/env bash
set -u
CAND="$1"
SIZE=$(stat -c%s "$CAND" 2>/dev/null || echo 0)
OVERLAY=$(mktemp -d "{work}/overlay.XXXXXX")
mkdir -p "$OVERLAY/$(dirname {json.dumps(target_rel)})"
cp -f "$CAND" "$OVERLAY/{target_rel}"
CACHE_ENTRY={json.dumps(str(entry_path))} \\
CACHE_REAL_PREDICT={json.dumps(str(entry["real_predict"]))} \\
{json.dumps(str(CLIENT))} "$OVERLAY" >/dev/null 2>&1
RC=$?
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
                    'CACHE_HOST': '127.0.0.1', 'CACHE_PORT': str(port),
                    'CACHE_FAIL_POLICY': 'closed', 'CACHE_TIMEOUT': '10',
                    'CACHE_CLIENT_ERROR_LOG': str(run_dir / 'cache_errors.log'),
                    'PREDICT_TIMEOUT': str(a.call_timeout),
                })
                if pool_info:
                    env['PREDICT_POOL_STATE'] = pool_info['state']
                    env['PREDICT_POOL_DIR'] = pool_info['dir']
                t0 = time.time()
                p = subprocess.run(cmd, cwd=str(work), env=env,
                                   stdout=open(run_dir / 'reducer.stdout', 'w'),
                                   stderr=open(run_dir / 'reducer.stderr', 'w'),
                                   timeout=a.entry_timeout, start_new_session=True)
                elapsed = round(time.time() - t0, 3)
                rec = {'entry': entry_path.name, 'target': target_rel,
                       'elapsed_s': elapsed, 'rc': p.returncode,
                       'first_success': marker.is_file(),
                       'orig_bytes': orig_size}
                if marker.is_file():
                    parts = marker.read_text().split()
                    rec['reduced_bytes'] = int(parts[1])
                    rec['saved'] = str(save)
                    # verify one cache hit on the saved reduced candidate
                    over = run_dir / 'hit_overlay'
                    if over.exists():
                        shutil.rmtree(over)
                    (over / target_rel).parent.mkdir(parents=True, exist_ok=True)
                    shutil.copy2(save, over / target_rel)
                    hit_env = env.copy()
                    hit_env['CACHE_ENTRY'] = str(entry_path)
                    hit_env['CACHE_REAL_PREDICT'] = str(entry['real_predict'])
                    ht0 = time.time()
                    hr = subprocess.run([str(CLIENT), str(over)], env=hit_env,
                                        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                                        timeout=a.call_timeout + 30)
                    rec['hit_rc'] = hr.returncode
                    rec['hit_s'] = round(time.time() - ht0, 3)
                    rec['ok'] = (hr.returncode == 0 and rec['hit_s'] < elapsed)
                else:
                    rec['ok'] = False
                stop_pool(pool_info)
                pool_info = None
                return rec
            except subprocess.TimeoutExpired:
                stop_pool(pool_info)
                return {'entry': entry_path.name, 'ok': False, 'error': 'timeout'}
            except Exception as e:
                stop_pool(pool_info)
                return {'entry': entry_path.name, 'ok': False, 'error': repr(e)}

        results = []
        with concurrent.futures.ThreadPoolExecutor(max_workers=a.workers) as ex:
            for rec in ex.map(one, metas):
                results.append(rec)
                print(json.dumps(rec), flush=True)
        ok = [r for r in results if r.get('ok')]
        bad = [r for r in results if not r.get('ok')]
        report = {'total': len(results), 'ok': len(ok), 'failed': bad, 'results': results}
        Path(a.report).write_text(json.dumps(report, indent=2, ensure_ascii=False))
        print(f'SUMMARY total={len(results)} ok={len(ok)} failed={len(bad)}')
        return 0 if not bad else 1
    finally:
        if server.poll() is None:
            server.send_signal(signal.SIGTERM)
            try:
                server.wait(timeout=5)
            except subprocess.TimeoutExpired:
                server.kill(); server.wait()
        try:
            port_file.unlink()
        except FileNotFoundError:
            pass


if __name__ == '__main__':
    sys.exit(main())
