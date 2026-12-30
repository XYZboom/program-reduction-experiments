#!/usr/bin/env python3
"""Move the current process into a task cgroup, drop privileges, then exec.

Run this helper with sudo/passwordless sudo from the scheduler.  It writes its
own PID to the target cgroup's cgroup.procs while still root, drops to the
invoking uid/gid, and execs the adapter command.  All descendants inherit the
task cgroup, giving an exact host-side memory.peak for reducer/adapter/cache
server (the oracle container is measured separately via its Docker cgroup).
"""
import argparse
import json
import os
import pwd
import sys


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--cgroup", required=True)
    ap.add_argument("--uid", type=int, required=True)
    ap.add_argument("--gid", type=int, required=True)
    ap.add_argument("--cwd", default=None)
    ap.add_argument("--cpu", type=int, default=None)
    ap.add_argument("--env-json", default="{}")
    ap.add_argument("cmd", nargs=argparse.REMAINDER)
    ns = ap.parse_args()
    cmd = list(ns.cmd)
    if cmd and cmd[0] == "--":
        cmd = cmd[1:]
    if not cmd:
        raise SystemExit("command required after --")
    if os.geteuid() != 0:
        raise SystemExit("task_cgroup_exec must be run as root (use sudo -n)")
    cg = os.path.join("/sys/fs/cgroup", ns.cgroup.lstrip("/"))
    if not os.path.isdir(cg):
        raise SystemExit(f"task cgroup does not exist: {cg}")
    with open(os.path.join(cg, "cgroup.procs"), "w") as f:
        f.write(str(os.getpid()))
    # Also move the sudo parent into this task cgroup and pin it to the same
    # reducer CPU; otherwise the sleeping sudo parent stays on the scheduler's
    # cgroup / arbitrary CPUs and shows up as a task process outside the pair.
    parent = os.getppid()
    if parent > 1:
        try:
            with open(os.path.join(cg, "cgroup.procs"), "w") as f:
                f.write(str(parent))
        except Exception:
            pass
    if ns.cpu is not None:
        try:
            os.sched_setaffinity(0, {ns.cpu})
        except Exception:
            pass
        if parent > 1:
            try:
                os.sched_setaffinity(parent, {ns.cpu})
            except Exception:
                pass
    try:
        env_over = json.loads(ns.env_json)
    except Exception as e:
        raise SystemExit(f"invalid env json: {e}")
    env = os.environ.copy()
    env.update({str(k): str(v) for k, v in env_over.items()})
    if ns.cwd:
        os.chdir(ns.cwd)
    # Drop privileges after cgroup migration, preserving the invoking user's
    # supplementary groups (notably the docker group; clearing them makes the
    # adapter's docker client fail with permission denied).
    pw = pwd.getpwuid(ns.uid)
    os.initgroups(pw.pw_name, ns.gid)
    os.setgid(ns.gid)
    os.setuid(ns.uid)
    os.execvpe(cmd[0], cmd, env)
    return 127


if __name__ == "__main__":
    sys.exit(main())
