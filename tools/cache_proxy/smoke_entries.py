#!/usr/bin/env python3
"""Fast all-entry cache smoke test.

For every dataset entry, submit the entry's own original seed as the first
candidate, require the first (cache miss) call to return 0, then require the
second call to be a fast cache hit with the same exit code, and stop for that
entry.  No reduction is run.
"""
import argparse
import concurrent.futures
import json
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
SERVER = HERE / 'server.py'
CLIENT = HERE / 'client.sh'


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--dataset-root', default=os.path.join(os.environ.get('DATASET_ROOT', os.path.expanduser('~/program-reduction-dataset')), 'datasets'))
    ap.add_argument('--db', default='/tmp/cache_proxy_smoke.sqlite')
    ap.add_argument('--events', default='/tmp/cache_proxy_smoke_events.jsonl')
    ap.add_argument('--report', default='/tmp/cache_proxy_smoke.json')
    ap.add_argument('--workers', type=int, default=4)
    ap.add_argument('--oracle-timeout', type=int, default=60)
    ap.add_argument('--cache-timeout', type=int, default=10)
    a = ap.parse_args()
    root = Path(a.dataset_root).expanduser().resolve()
    port_file = Path(a.db + f'.port.{os.getpid()}')
    for p in [Path(a.db), Path(a.db + '-wal'), Path(a.db + '-shm'), Path(a.events), port_file]:
        try:
            p.unlink()
        except FileNotFoundError:
            pass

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
                    port = int(port_file.read_text().strip())
                    break
                except ValueError:
                    pass
            if server.poll() is not None:
                break
            time.sleep(0.025)
        if not port:
            raise SystemExit(f'cache server failed to start (rc={server.poll()})')

        entries = []
        for mp in sorted(root.glob('*/*/metadata.json')):
            meta = json.loads(mp.read_text())
            entry = mp.parent
            inp = meta.get('input') or {}
            targets = inp.get('reduction_targets') or inp.get('files') or []
            if len(targets) == 1:
                cand = entry / targets[0]
            else:
                cand = entry / inp.get('directory', 'input')
            entries.append((entry, meta.get('entry_id') or entry.name, cand))

        def one(item):
            entry, entry_id, cand = item
            env = os.environ.copy()
            env.update({
                'CACHE_HOST': '127.0.0.1',
                'CACHE_PORT': str(port),
                'CACHE_ENTRY': str(entry),
                'CACHE_REAL_PREDICT': str(entry / 'predict.sh'),
                'CACHE_FAIL_POLICY': 'closed',
                'CACHE_TIMEOUT': str(a.cache_timeout),
                'PREDICT_TIMEOUT': str(a.oracle_timeout),
            })
            rec = {'entry': entry_id, 'candidate': str(cand)}
            try:
                t0 = time.time()
                r1 = subprocess.run([str(CLIENT), str(cand)], env=env,
                                    stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                                    timeout=a.oracle_timeout + 30)
                rec['miss_rc'] = r1.returncode
                rec['miss_s'] = round(time.time() - t0, 3)
                t0 = time.time()
                r2 = subprocess.run([str(CLIENT), str(cand)], env=env,
                                    stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                                    timeout=a.oracle_timeout + 30)
                rec['hit_rc'] = r2.returncode
                rec['hit_s'] = round(time.time() - t0, 3)
                rec['seed_ok'] = (r1.returncode == 0)
                rec['cache_ok'] = (r1.returncode == r2.returncode
                                  and rec['hit_s'] < rec['miss_s'])
                rec['ok'] = rec['seed_ok'] and rec['cache_ok']
            except Exception as e:
                rec['ok'] = False
                rec['error'] = repr(e)
            return rec

        results = []
        with concurrent.futures.ThreadPoolExecutor(max_workers=a.workers) as ex:
            for rec in ex.map(one, entries):
                results.append(rec)
                print(json.dumps(rec), flush=True)
        ok = [r for r in results if r.get('ok')]
        cache_ok = [r for r in results if r.get('cache_ok')]
        seed_ok = [r for r in results if r.get('seed_ok')]
        bad = [r for r in results if not r.get('ok')]
        report = {'total': len(results), 'ok': len(ok), 'cache_ok': len(cache_ok),
                  'seed_ok': len(seed_ok), 'failed': bad, 'results': results}
        Path(a.report).write_text(json.dumps(report, indent=2, ensure_ascii=False))
        print(f'SUMMARY total={len(results)} ok={len(ok)} cache_ok={len(cache_ok)} '
              f'seed_ok={len(seed_ok)} failed={len(bad)}')
        return 0 if not bad else 1
    finally:
        if server.poll() is None:
            server.send_signal(signal.SIGTERM)
            try:
                server.wait(timeout=5)
            except subprocess.TimeoutExpired:
                server.kill()
                server.wait()
        try:
            port_file.unlink()
        except FileNotFoundError:
            pass


if __name__ == '__main__':
    sys.exit(main())
