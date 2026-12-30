#!/usr/bin/env python3
"""Run one dataset adapter invocation with the external cache proxy.

Starts one cache server for this task, runs the chosen adapter under
CACHE_PREDICT, and stops the server on exit.  The oracle script itself is never
modified; the adapter passes CACHE_REAL_PREDICT / CACHE_ENTRY to the wrapper.
"""
import argparse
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
    ap = argparse.ArgumentParser(add_help=False)
    ap.add_argument('--adapter', default=str(HERE.parent / 'adapters_wdd' / 'run_adapter.py'))
    ap.add_argument('--cache-db', required=True)
    ap.add_argument('--cache-mode', choices=['off', 'cold', 'warm'], default='warm')
    ap.add_argument('--cache-events', default='')
    ap.add_argument('--cache-run-id', default='')
    ap.add_argument('--cache-tool', default='')
    ap.add_argument('--cache-fail-policy', choices=['closed', 'oracle'], default='closed')
    ap.add_argument('--cache-client-error-log', default='')
    ap.add_argument('--server-log', default='')
    cache_args, adapter_args = ap.parse_known_args()
    if not adapter_args:
        raise SystemExit('adapter arguments required after cache options')
    if not CLIENT.is_file():
        raise SystemExit(f'cache client not found: {CLIENT}')

    port_file = Path(cache_args.cache_db + f'.port.{os.getpid()}')
    try:
        port_file.unlink()
    except FileNotFoundError:
        pass
    server_cmd = [
        sys.executable, str(SERVER),
        '--db', cache_args.cache_db,
        '--mode', cache_args.cache_mode,
        '--port', '0',
        '--port-file', str(port_file),
    ]
    if cache_args.cache_events:
        server_cmd += ['--events', cache_args.cache_events]
    if cache_args.cache_run_id:
        server_cmd += ['--run-id', cache_args.cache_run_id]
    if cache_args.cache_tool:
        server_cmd += ['--tool', cache_args.cache_tool]
    server_log = open(cache_args.server_log, 'w') if cache_args.server_log else subprocess.DEVNULL
    server = subprocess.Popen(server_cmd, stdout=server_log, stderr=subprocess.STDOUT)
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
        env = os.environ.copy()
        env.update({
            'CACHE_PREDICT': str(CLIENT),
            'CACHE_HOST': '127.0.0.1',
            'CACHE_PORT': str(port),
            'CACHE_FAIL_POLICY': cache_args.cache_fail_policy,
        })
        if cache_args.cache_client_error_log:
            env['CACHE_CLIENT_ERROR_LOG'] = cache_args.cache_client_error_log
        proc = subprocess.run([sys.executable, cache_args.adapter] + adapter_args, env=env)
        return proc.returncode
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
