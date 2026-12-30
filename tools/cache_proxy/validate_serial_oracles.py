#!/usr/bin/env python3
"""Validate serialized oracle copies against original predict.sh on seed files.

Runs each entry's original and serial-oracle predict.sh in the same pool
container (one CPU, pinned to a worker core) and compares verdicts.
"""
import argparse
import concurrent.futures
import hashlib
import importlib.util
import json
import os
import queue
import shutil
import subprocess
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from serial_predict import make_serial_entry

ROOT = Path(os.environ.get('DATASET_ROOT', str(Path.home() / 'program-reduction-dataset'))).expanduser().resolve() / 'datasets'
STATE = Path(os.environ.get('SERIAL_VALIDATION_DIR', '/tmp/serial_oracle_validation'))


def start_pool(entry_id, image, run_dir, cpus, cpuset=None, cgroup_parent='exp.slice'):
    pool_dir = run_dir / '.pool'
    if pool_dir.exists():
        shutil.rmtree(pool_dir, ignore_errors=True)
    pool_dir.mkdir(parents=True, exist_ok=True)
    os.chmod(pool_dir, 0o700)
    name = f'serial-val-{entry_id}-{os.getpid()}'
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
    cmd[2:2] = ['--cpus', str(cpus)]
    if cpuset:
        cmd[2:2] = ['--cpuset-cpus', str(cpuset)]
    if cgroup_parent:
        cmd[2:2] = ['--cgroup-parent', cgroup_parent]
    p = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, errors='replace')
    if p.returncode != 0:
        raise RuntimeError(f'docker run failed: {p.stderr[:300]}')
    return {'name': name, 'state': str(state), 'dir': str(pool_dir)}


def run_one(script, candidate, pool, timeout=260):
    env = os.environ.copy()
    env.update({
        'PREDICT_POOL_STATE': pool['state'],
        'PREDICT_POOL_DIR': pool['dir'],
        'PREDICT_TIMEOUT': '240',
    })
    t0 = time.monotonic()
    p = subprocess.run(['bash', str(script), str(candidate)], cwd=str(Path(script).parent),
                       env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                       text=True, errors='replace', timeout=timeout)
    return {'rc': p.returncode, 'seconds': round(time.monotonic() - t0, 3),
            'tail': p.stdout[-300:]}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--workers', type=int, default=4)
    ap.add_argument('--only', default='')
    ap.add_argument('--report', default=str(STATE / 'report.json'))
    ap.add_argument('--modes', default='seed')
    a = ap.parse_args()
    STATE.mkdir(parents=True, exist_ok=True)
    serial_root = STATE / 'serial_entries'
    metas = sorted(ROOT.glob('*/*/metadata.json'))
    if a.only:
        want = set(a.only.split(','))
        metas = [m for m in metas if m.parent.name in want]
    slots = queue.Queue()
    for i in range(a.workers):
        slots.put(str(8 + i))
    log_path = STATE / f'progress_{os.getpid()}.jsonl'
    log = open(log_path, 'a', buffering=1)

    def task(mp):
        entry_path = mp.parent
        eid = entry_path.name
        slot = slots.get()
        pool = None
        rec = {'entry': eid, 'slot': slot}
        try:
            meta = json.loads(mp.read_text())
            image = meta.get('image')
            run_dir = STATE / 'runs' / eid
            if run_dir.exists():
                shutil.rmtree(run_dir, ignore_errors=True)
            run_dir.mkdir(parents=True)
            serial = make_serial_entry(entry_path, serial_root / eid)
            # Fresh pool per oracle run: reusing one container across the
            # original and serial scripts lets the serial script inherit
            # background jcd daemons from the original run.
            cand = entry_path / 'input' / meta.get('input', {}).get('reduction_targets', [''])[0] if False else None
            # choose the seed/reduction target documented in metadata
            targets = meta.get('input', {}).get('reduction_targets') or []
            if len(targets) > 1:
                # multi-target entries require the candidate directory (joint
                # reduction); input/seed is the documented seed tree.
                cand = entry_path / 'input' / 'seed'
                if not cand.is_dir():
                    import posixpath
                    cand = entry_path / posixpath.commonpath(targets)
            elif targets:
                cand = entry_path / targets[0]
            else:
                cand = entry_path / 'input' / 'seed'
            if not cand.exists():
                cand = next((entry_path / 'input').rglob('*'))
            s_cand = serial / cand.relative_to(entry_path)
            if a.modes == 'reject':
                rroot = STATE / 'reject_candidates' / eid
                if rroot.exists():
                    shutil.rmtree(rroot)
                if len(targets) > 1:
                    rel = Path(targets[0]).relative_to('input')
                    rfile = rroot / rel
                    rfile.parent.mkdir(parents=True, exist_ok=True)
                    rfile.write_text('')
                    cand = rroot
                else:
                    rroot.mkdir(parents=True, exist_ok=True)
                    rfile = rroot / 'reject_candidate'
                    rfile.write_text('')
                    cand = rfile
                s_cand = cand
            pool = start_pool(eid, image, run_dir, 1, slot, 'exp.slice')
            rec['orig'] = run_one(entry_path / 'predict.sh', cand, pool)
            subprocess.run(['docker', 'rm', '-f', pool['name']], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            pool = start_pool(eid, image, run_dir, 1, slot, 'exp.slice')
            rec['serial'] = run_one(serial / 'predict.sh', s_cand, pool)
            rec['equal'] = rec['orig']['rc'] == rec['serial']['rc']
            rec['seed_preserved_serial'] = rec['serial']['rc'] == 0
            rec['candidate'] = str(cand)
        except Exception as ex:
            rec['error'] = repr(ex)
            rec['equal'] = False
        finally:
            if pool:
                subprocess.run(['docker', 'rm', '-f', pool['name']], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            slots.put(slot)
        log.write(json.dumps(rec) + '\n')
        return rec

    with concurrent.futures.ThreadPoolExecutor(max_workers=a.workers) as ex:
        results = list(ex.map(task, metas))
    ok = [r for r in results if r.get('equal')]
    bad = [r for r in results if not r.get('equal')]
    print(json.dumps({'entries': len(results), 'equal': len(ok), 'mismatch': len(bad),
                      'mismatches': [{'entry': r['entry'], 'orig': r.get('orig'), 'serial': r.get('serial'), 'error': r.get('error')} for r in bad],
                      'rows': results}, indent=2))
    Path(a.report).write_text(json.dumps(results, indent=2))


if __name__ == '__main__':
    main()
