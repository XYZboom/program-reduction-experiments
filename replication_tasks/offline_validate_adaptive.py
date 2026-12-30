#!/usr/bin/env python3
"""Offline validation for the adaptive scheduler.

Runs without touching the active experiment:
  * unit tests (policy, predictor, matrix/order);
  * plan-only task/queue reconstruction against the current dataset/result roots;
  * read-only cgroup observation functions on /proc and an existing container;
  * a tiny 64-MiB smoke task through Scheduler.launch()->sample->reap->cleanup
    (creates only a temporary exp.slice/tasks/<validate> cgroup).
"""
import json
import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path

TASKS_DIR = Path(__file__).resolve().parent
DATA = TASKS_DIR.parent
REPORT = TASKS_DIR / "adaptive_offline_validation.json"


def run(cmd, **kw):
    return subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                          text=True, timeout=kw.pop("timeout", 120), **kw)


def main() -> int:
    checks = []

    # 1) unit tests
    r = run([sys.executable, "-W", "ignore", "-m", "unittest",
             "replication_tasks.tests.test_adaptive_scheduler", "-q"],
            cwd=str(DATA), timeout=120)
    checks.append({"name": "unit_tests", "ok": r.returncode == 0,
                   "detail": r.stdout.strip()[-1500:]})
    print(r.stdout.strip())

    # 2) plan-only against the live task/result trees (no writes)
    env = os.environ.copy()
    env["ENTRY_DEFER"] = "javac-8242022,javac-8319461"
    env["CACHE_ENABLED"] = "1"
    r = run([sys.executable, str(TASKS_DIR / "run_adaptive_cached.py"), "--plan-only"],
            cwd=str(DATA), env=env, timeout=120)
    plan = {}
    try:
        text = r.stdout[r.stdout.find("{"):]
        plan = json.loads(text)
    except Exception:
        pass
    checks.append({
        "name": "plan_only",
        "ok": (r.returncode == 0 and plan.get("tasks_total") == 1210
               and plan.get("tasks_by_source", {}).get("cdd") == 440
               and plan.get("tasks_by_source", {}).get("wdd") == 770
               and plan.get("entries") == 35),
        "detail": {k: plan.get(k) for k in (
            "tasks_total", "tasks_remaining", "tasks_skipped_existing",
            "skipped_by_source", "groups_remaining", "tasks_by_source",
            "remaining_by_source", "entries", "first", "last")},
    })
    print("plan:", json.dumps(checks[-1]["detail"], ensure_ascii=False))

    # 3) scheduler launch/sample/reap/cleanup smoke with a 64-MiB fake task
    sys.path.insert(0, str(TASKS_DIR))
    import run_adaptive_cached as rmod
    from adaptive_core import AdaptiveConfig, Task, TaskGroup

    tmp = tempfile.TemporaryDirectory(prefix="adaptive_validate_")
    tmpdir = Path(tmp.name)
    old_roots = (rmod.CDD_RUN_ROOT, rmod.WDD_RUN_ROOT, rmod.HISTORY_PATH)
    rmod.CDD_RUN_ROOT = tmpdir / "cdd_root"
    rmod.WDD_RUN_ROOT = tmpdir / "wdd_root"
    rmod.HISTORY_PATH = tmpdir / "history.jsonl"
    smoke_ok = False
    smoke_detail = {}
    try:
        cfg = AdaptiveConfig(max_workers=1, initial_workers=1, oracle_cpu_base=8,
                             reducer_cpu_base=24, ramp_observe_seconds=0.0)
        sched = rmod.Scheduler(cfg)
        sched.log_path = tmpdir / "adaptive.log"
        task = Task(source="cdd", entry="validate-entry", edir=str(tmpdir),
                    language="rust", experiment="CDD", reducer="validate_reducer",
                    repeat=1, used_by="CDD", index=0)
        group = TaskGroup(key=task.group_key, tasks=[task])

        def fake_cmd_env(t, slot, out):
            code = ("import time, json, pathlib\n"
                    "a=bytearray(64*1024*1024)\n"
                    f"pathlib.Path({str(out / 'result.json')!r}).write_text(json.dumps({{'status':'ok','wall_seconds':0.1}}))\n"
                    "time.sleep(1.0)\n"
                    "print('smoke_ok', flush=True)\n")
            return [sys.executable, "-c", code], {"PYTHONUNBUFFERED": "1"}

        sched._build_cmd_env = fake_cmd_env
        sched.launch(group, task, time.time())
        deadline = time.time() + 20
        while sched.active and time.time() < deadline:
            now = time.time()
            sched.sample_active(now)
            sched.reap(now)
            time.sleep(0.05)
        ok_done = not sched.active
        task_out = rmod.CDD_RUN_ROOT / task.entry / task.reducer / "r1"
        memfile = task_out / "task_memory.json"
        mem = json.loads(memfile.read_text()) if memfile.is_file() else {}
        hist_lines = 0
        if rmod.HISTORY_PATH.is_file():
            hist_lines = len([x for x in rmod.HISTORY_PATH.read_text().splitlines() if x.strip()])
        # task cgroup should be gone after cleanup
        leftovers = [str(p) for p in Path("/sys/fs/cgroup/exp.slice/tasks").glob("*validate*")]
        smoke_ok = (ok_done and mem.get("peak_bytes", 0) >= 32 * 1024 * 1024
                    and hist_lines >= 1
                    and (rmod.CDD_RUN_ROOT / "task_results_full.jsonl").is_file()
                    and not leftovers)
        smoke_detail = {
            "finished": ok_done,
            "memory_peak_bytes": mem.get("peak_bytes"),
            "host_peak_bytes": mem.get("host_peak_bytes"),
            "container_peak_bytes": mem.get("container_peak_bytes"),
            "samples": mem.get("samples"),
            "history_lines": hist_lines,
            "leftover_cgroups": leftovers,
            "stdout": (task_out / "adapter.stdout").read_text(errors="replace")[-200:] if (task_out / "adapter.stdout").is_file() else "",
        }
    except Exception as e:
        smoke_detail = {"error": repr(e)}
    finally:
        rmod.CDD_RUN_ROOT, rmod.WDD_RUN_ROOT, rmod.HISTORY_PATH = old_roots
        tmp.cleanup()
    checks.append({"name": "scheduler_cgroup_smoke", "ok": smoke_ok,
                   "detail": smoke_detail})
    print("smoke:", json.dumps(smoke_detail, ensure_ascii=False))

    # 4) read-only container cgroup reader check
    cg_ok = True
    cg_detail = {}
    try:
        names = run(["docker", "ps", "--format", "{{.Names}}"], timeout=20).stdout.splitlines()
        name = next((n for n in names if n.startswith("cdd-pool-") or n.startswith("wdd-pool-")), "")
        if name:
            cg = rmod._container_cgroup_path(name)
            mem = rmod._read_cgroup_mem(cg) if cg else (0, 0)
            cg_detail = {"container": name, "cgroup": str(cg) if cg else None,
                         "current": mem[0], "peak": mem[1]}
            cg_ok = bool(cg and cg.is_dir() and mem[1] > 0)
        else:
            cg_detail = {"container": None, "note": "no active pool container; skipped"}
    except Exception as e:
        cg_ok = False
        cg_detail = {"error": repr(e)}
    checks.append({"name": "container_cgroup_read", "ok": cg_ok, "detail": cg_detail})
    print("container:", json.dumps(cg_detail, ensure_ascii=False))

    report = {
        "timestamp": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        "all_ok": all(c["ok"] for c in checks),
        "checks": checks,
    }
    REPORT.write_text(json.dumps(report, ensure_ascii=False, indent=2))
    print("all_ok=", report["all_ok"], "report=", REPORT)
    return 0 if report["all_ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
