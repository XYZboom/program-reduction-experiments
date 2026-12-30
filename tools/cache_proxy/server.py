#!/usr/bin/env python3
"""External cache store for program-reduction oracle calls.

This server is wrapper-side only: it never runs the oracle.  The wrapper client
runs the dataset's original predict.sh on a miss and reports the oracle time
and exit code back here.

Protocol (newline-delimited localhost TCP):
  L<TAB>entry_dir<TAB>candidate
      -> H<TAB>exit_code<TAB>stored_miss_wall_ns
      -> M<TAB>cache_key<TAB>candidate_sha256<TAB>kind
  S<TAB>entry_dir<TAB>cache_key<TAB>candidate_sha256<TAB>kind<TAB>miss_ns<TAB>rc
      -> OK
"""
import argparse
import hashlib
import json
import os
import signal
import socketserver
import sqlite3
import sys
import threading
import time
from pathlib import Path

SCHEMA_VERSION = 'v2'
TABLE = 'verdict_cache_v2'


def sha256_file(p):
    h = hashlib.sha256()
    with open(p, 'rb') as f:
        for chunk in iter(lambda: f.read(1 << 20), b''):
            h.update(chunk)
    return h.hexdigest()


def candidate_digest(path):
    p = Path(path)
    if p.is_file():
        return sha256_file(p), 'file'
    h = hashlib.sha256()
    for q in sorted(p.rglob('*')):
        if q.is_file():
            rel = q.relative_to(p).as_posix().encode()
            h.update(b'F\0' + rel + b'\0')
            h.update(bytes.fromhex(sha256_file(q)))
    return h.hexdigest(), 'dir'


def read_entry_identity(entry_dir):
    entry = Path(entry_dir).resolve()
    meta_path = entry / 'metadata.json'
    if not meta_path.is_file():
        raise ValueError(f'metadata.json not found in {entry}')
    meta = json.loads(meta_path.read_text())
    predict = entry / meta.get('entry_point', 'predict.sh')
    if not predict.is_file():
        raise ValueError(f'predict.sh not found: {predict}')
    predict_sha = sha256_file(predict)
    oracle_sha = (meta.get('oracle') or {}).get('canonical_sha256') or predict_sha
    image_id = meta.get('image_id') or ''
    if not image_id:
        raise ValueError(f'entry {entry} has no image_id; refusing non-immutable cache key')
    inp = meta.get('input') or {}
    targets = inp.get('reduction_targets') or inp.get('files') or []
    if not targets:
        raise ValueError(f'entry {entry} has no reduction_targets/files')
    targets_hash = hashlib.sha256(
        json.dumps(sorted(str(x) for x in targets), separators=(',', ':')).encode()
    ).hexdigest()
    return {
        'entry_dir': str(entry),
        'entry_id': meta.get('entry_id') or entry.name,
        'oracle_sha256': oracle_sha,
        'predict_sha256': predict_sha,
        'image_id': image_id,
        'targets_hash': targets_hash,
    }


SCHEMA = f'''
    CREATE TABLE IF NOT EXISTS {TABLE} (
      cache_key TEXT PRIMARY KEY,
      schema_version TEXT NOT NULL,
      entry_id TEXT NOT NULL,
      entry_dir TEXT NOT NULL,
      oracle_sha256 TEXT NOT NULL,
      predict_sha256 TEXT NOT NULL,
      image_id TEXT NOT NULL,
      candidate_sha256 TEXT NOT NULL,
      targets_hash TEXT NOT NULL,
      kind TEXT NOT NULL,
      verdict INTEGER NOT NULL,
      oracle_exit_code INTEGER NOT NULL,
      oracle_miss_wall_ns INTEGER NOT NULL,
      created_at TEXT NOT NULL
    );
'''


def db_retry(fn, retries=8):
    last = None
    for i in range(retries):
        try:
            return fn()
        except sqlite3.OperationalError as e:
            last = e
            time.sleep(0.05 * (2 ** min(i, 5)))
    raise last


class Handler(socketserver.StreamRequestHandler):
    def handle(self):
        raw = self.rfile.readline().decode('utf-8', 'replace').rstrip('\n')
        if not raw:
            return
        parts = raw.split('\t')
        s = self.server
        try:
            if parts[0] == 'L':
                entry_dir = parts[1] or s.default_entry
                candidate = parts[2]
                ident = s.identity(entry_dir)
                t0 = time.monotonic_ns()
                cand_sha, kind = candidate_digest(candidate)
                key = hashlib.sha256(('\0'.join([
                    SCHEMA_VERSION, ident['entry_id'], ident['oracle_sha256'],
                    ident['predict_sha256'], ident['image_id'],
                    ident['targets_hash'], cand_sha, kind,
                ])).encode()).hexdigest()
                if s.mode in ('cold', 'warm'):
                    def lookup():
                        con = sqlite3.connect(s.db, timeout=30)
                        try:
                            con.execute('PRAGMA busy_timeout=30000')
                            row = con.execute(
                                f'SELECT oracle_exit_code, oracle_miss_wall_ns '
                                f'FROM {TABLE} WHERE cache_key=?', (key,)
                            ).fetchone()
                            return row
                        finally:
                            con.close()
                    row = db_retry(lookup)
                    if row is not None:
                        code = int(row[0]); miss_ns = int(row[1])
                        s.log('hit', entry_id=ident['entry_id'], key=key,
                              candidate_sha256=cand_sha, lookup_ns=time.monotonic_ns() - t0,
                              stored_miss_ns=miss_ns, exit_code=code)
                        self.wfile.write(f'H\t{code}\t{miss_ns}\n'.encode())
                        return
                if s.mode == 'off':
                    self.wfile.write(f'M\t\t{cand_sha}\t{kind}\n'.encode())
                else:
                    self.wfile.write(f'M\t{key}\t{cand_sha}\t{kind}\n'.encode())
                return

            if parts[0] == 'S':
                _, entry_dir, key, cand_sha, kind, miss_ns, rc = parts
                miss_ns = int(miss_ns); rc = int(rc)
                ident = s.identity(entry_dir or s.default_entry)
                if s.mode in ('cold', 'warm') and rc in (0, 1):
                    def store():
                        con = sqlite3.connect(s.db, timeout=30)
                        try:
                            con.execute('PRAGMA busy_timeout=30000')
                            con.execute(
                                f'INSERT OR REPLACE INTO {TABLE}('
                                'cache_key,schema_version,entry_id,entry_dir,oracle_sha256,'
                                'predict_sha256,image_id,candidate_sha256,targets_hash,kind,'
                                'verdict,oracle_exit_code,oracle_miss_wall_ns,created_at) '
                                'VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)',
                                (key, SCHEMA_VERSION, ident['entry_id'], ident['entry_dir'],
                                 ident['oracle_sha256'], ident['predict_sha256'],
                                 ident['image_id'], cand_sha, ident['targets_hash'],
                                 kind, 1 if rc == 0 else 0, rc, miss_ns,
                                 time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())),
                            )
                            con.commit()
                        finally:
                            con.close()
                    db_retry(store)
                s.log('miss' if s.mode in ('cold', 'warm') else 'off',
                      entry_id=ident['entry_id'], key=key, candidate_sha256=cand_sha,
                      lookup_ns=0, oracle_ns=miss_ns, exit_code=rc)
                self.wfile.write(b'OK\n')
                return
            self.wfile.write(b'ERR\n')
        except Exception as e:
            s.log('error', error=repr(e), request=raw[:500])
            try:
                self.wfile.write(b'ERR\n')
            except OSError:
                pass


class Server(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True

    def identity(self, entry_dir):
        key = str(Path(entry_dir).resolve())
        with self.ident_lock:
            if key not in self.identities:
                self.identities[key] = read_entry_identity(key)
            return self.identities[key]

    def log(self, event, **kw):
        if not self.events:
            return
        rec = {'run_id': self.run_id, 'tool': self.tool, 'event': event,
               'ts_ns': time.time_ns(), **kw}
        with self.log_lock:
            with open(self.events, 'a') as f:
                f.write(json.dumps(rec) + '\n')


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--db', required=True)
    ap.add_argument('--entry', default='')
    ap.add_argument('--mode', choices=['off', 'cold', 'warm'], default='warm')
    ap.add_argument('--events', default='')
    ap.add_argument('--run-id', default='')
    ap.add_argument('--tool', default='')
    ap.add_argument('--host', default='127.0.0.1')
    ap.add_argument('--port', type=int, default=0)
    ap.add_argument('--port-file', default='')
    a = ap.parse_args()

    if a.mode in ('cold', 'warm'):
        con = sqlite3.connect(a.db, timeout=30)
        con.execute('PRAGMA busy_timeout=30000')
        con.executescript('PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL; ' + SCHEMA)
        con.commit(); con.close()

    srv = Server((a.host, a.port), Handler)
    srv.db = a.db
    srv.mode = a.mode
    srv.events = a.events
    srv.run_id = a.run_id
    srv.tool = a.tool
    srv.default_entry = a.entry
    srv.identities = {}
    srv.ident_lock = threading.Lock()
    srv.log_lock = threading.Lock()
    actual_port = srv.server_address[1]
    if a.port_file:
        Path(a.port_file).write_text(str(actual_port))
    print(f'listening {a.host}:{actual_port}', flush=True)

    def stop(signum, frame):
        threading.Thread(target=srv.shutdown, daemon=True).start()

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    try:
        srv.serve_forever()
    finally:
        srv.server_close()
        if a.port_file:
            try:
                Path(a.port_file).unlink()
            except FileNotFoundError:
                pass


if __name__ == '__main__':
    main()
