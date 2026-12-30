#!/usr/bin/env python3
"""Adaptive memory-gated scheduler for the cached CDD/ProbDD + WDD/SFC matrix.

Key properties:
  * 8 exclusive physical-core slots: oracle on CPU 8+i, reducer on CPU 24+i
    (SMT sibling of the same physical core);
  * per-task host cgroup under exp.slice/tasks/<id> for exact host memory.peak;
  * oracle container memory measured from its Docker cgroup and summed with the
    host task cgroup (Docker's systemd driver does not accept nested cgroups);
  * initial 4 launches, then one-at-a-time ramp gated by observed memory,
    predicted peak, reserve, PSI and a 60 s observation window;
  * no freeze/preemption: denied tasks simply stay queued;
  * repeats of one (entry, reducer) remain strictly serial.
"""
from __future__ import annotations

import argparse
import datetime
import json
import math
import os
import queue
import shutil
import signal
import subprocess
import sys
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, List, Optional, Tuple

TASKS_DIR = Path(__file__).resolve().parent
DATA = TASKS_DIR.parent
CACHE_WRAPPER = DATA / "tools" / "cache_proxy" / "run_adapter_cached.py"
ADAPTER_CDD = DATA / "tools" / "adapters" / "run_adapter.py"
ADAPTER_WDD = DATA / "tools" / "adapters_wdd" / "run_adapter.py"
HELPER = TASKS_DIR / "task_cgroup_exec.py"
HISTORY_PATH = Path(os.environ.get(
    "MEMORY_HISTORY", str(DATA / "replication_runs" / "adaptive_memory_history.jsonl")))
CDD_RUN_ROOT = Path(os.environ.get(
    "CDD_RUN_ROOT", str(DATA / "replication_runs" / "cdd_probbd_cached")))
WDD_RUN_ROOT = Path(os.environ.get(
    "WDD_RUN_ROOT", str(DATA / "replication_runs" / "wdd_sfc_cached")))

sys.path.insert(0, str(TASKS_DIR))
from adaptive_core import (  # noqa: E402
    ActiveUsage, AdmissionDecision, AdmissionPolicy, AdaptiveConfig, GIB,
    MemoryPredictor, Prediction, Task, TaskGroup,
)

# Make scheduler's default queue match the approved javac-last queue unless the
# caller explicitly overrides it.
os.environ.setdefault("ENTRY_DEFER", "javac-8242022,javac-8319461")

import run_cdd_probbd_full as cdd_runner  # noqa: E402
import run_wdd_sfc_tasks as wdd_runner  # noqa: E402


# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
def _cfg_from_env() -> AdaptiveConfig:
    def gi(name, default):
        return int(os.environ.get(name, str(default)))

    def gf(name, default):
        return float(os.environ.get(name, str(default)))

    heavy = {x.strip() for x in os.environ.get(
        "HEAVY_ENTRIES", "javac-8242022,javac-8319461").split(",") if x.strip()}
    return AdaptiveConfig(
        max_workers=gi("MAX_WORKERS", 8),
        initial_workers=gi("INITIAL_WORKERS", 4),
        oracle_cpu_base=gi("ORACLE_CPU_BASE", 8),
        reducer_cpu_base=gi("REDUCER_CPU_BASE", 24),
        reserve_bytes=gi("MEMORY_RESERVE_BYTES", 8 * GIB),
        safety_factor=gf("MEMORY_SAFETY_FACTOR", 1.25),
        unseen_reducer_factor=gf("UNSEEN_REDUCER_FACTOR", 1.10),
        unknown_prior_bytes=gi("UNKNOWN_PRIOR_BYTES", 4 * GIB),
        heavy_prior_bytes=gi("HEAVY_PRIOR_BYTES", 16 * GIB),
        heavy_entries=frozenset(heavy),
        heavy_max_active=gi("HEAVY_MAX_ACTIVE", 2),
        unknown_max_active_per_entry=gi("UNKNOWN_MAX_ACTIVE_PER_ENTRY", 1),
        serialize_by_entry=os.environ.get("SERIALIZE_BY_ENTRY", "1") == "1",
        ramp_observe_seconds=gf("RAMP_OBSERVE_SECONDS", 60.0),
        psi_max_avg10=gf("PSI_MAX_AVG10", 25.0),
    )


# ---------------------------------------------------------------------------
# Task construction
# ---------------------------------------------------------------------------
def _interleave_groups(cdd_tasks: List[Task], wdd_tasks: List[Task]) -> List[Task]:
    """Interleave CDD and WDD reducer groups within one entry (2+2 worker mix)."""
    def grouped(tasks: List[Task]) -> List[List[Task]]:
        out: List[List[Task]] = []
        by = {}
        for t in tasks:
            key = (t.source, t.entry, t.reducer)
            if key not in by:
                by[key] = []
                out.append(by[key])
            by[key].append(t)
        return out

    cg = grouped(cdd_tasks)
    wg = grouped(wdd_tasks)
    out: List[Task] = []
    i = j = 0
    while i < len(cg) or j < len(wg):
        if i < len(cg):
            out.extend(cg[i]); i += 1
        if j < len(wg):
            out.extend(wg[j]); j += 1
    return out


def build_all_tasks() -> List[Task]:
    cdd_raw = cdd_runner.build_tasks()
    wdd_raw = wdd_runner.build_tasks()
    cdd_by_entry: Dict[str, List[Task]] = {}
    wdd_by_entry: Dict[str, List[Task]] = {}
    entry_order: List[str] = []
    for t in cdd_raw:
        eid, edir, lang, experiment, reducer, rep, used_by = t
        if eid not in cdd_by_entry and eid not in wdd_by_entry and eid not in entry_order:
            entry_order.append(eid)
        cdd_by_entry.setdefault(eid, []).append(Task(
            source="cdd", entry=eid, edir=edir, language=lang,
            experiment=experiment, reducer=reducer, repeat=rep, used_by=used_by))
    for t in wdd_raw:
        eid, edir, lang, group, reducer, rep = t
        if eid not in cdd_by_entry and eid not in wdd_by_entry and eid not in entry_order:
            entry_order.append(eid)
        wdd_by_entry.setdefault(eid, []).append(Task(
            source="wdd", entry=eid, edir=edir, language=lang,
            experiment=group, reducer=reducer, repeat=rep, group=group))
    ordered: List[Task] = []
    for eid in entry_order:
        ordered.extend(_interleave_groups(cdd_by_entry.get(eid, []),
                                          wdd_by_entry.get(eid, [])))
    # Assign a unique integer id for active-usage bookkeeping.
    from dataclasses import replace
    return [replace(t, index=i) for i, t in enumerate(ordered)]


def result_path(task: Task) -> Path:
    root = CDD_RUN_ROOT if task.source == "cdd" else WDD_RUN_ROOT
    return root / task.entry / task.reducer / f"r{task.repeat}" / "result.json"


def existing_result(task: Task) -> Optional[Tuple[Path, dict, str]]:
    p = result_path(task)
    if p.is_file():
        try:
            d = json.loads(p.read_text())
            if task.source == "cdd":
                if d.get("status") == "ok":
                    return p, d, "existing_ok"
            else:
                # Preserve current WDD behavior: any canonical result is skipped
                # (including known upstream reducer_error rows).
                return p, d, "existing"
        except Exception:
            pass
    if task.source == "cdd" and task.reducer == "probbd_hdd_probbd":
        alt = CDD_RUN_ROOT / task.entry / "cdd_hdd_probbd" / f"r{task.repeat}" / "result.json"
        if alt.is_file():
            try:
                d = json.loads(alt.read_text())
                if d.get("status") == "ok":
                    return alt, d, "legacy_cdd_hdd_probbd_ok"
            except Exception:
                pass
    return None


def build_groups(tasks: List[Task], key_fn=None) -> List[TaskGroup]:
    groups: List[TaskGroup] = []
    by = {}
    for t in tasks:
        key = key_fn(t) if key_fn else t.group_key
        if key not in by:
            by[key] = []
            groups.append(TaskGroup(key=key, tasks=by[key]))
        by[key].append(t)
    return groups


# ---------------------------------------------------------------------------
# Real memory observation
# ---------------------------------------------------------------------------
def _read_meminfo() -> Tuple[int, int]:
    vals = {}
    for line in Path("/proc/meminfo").read_text().splitlines():
        parts = line.split(":")
        if len(parts) == 2:
            k, v = parts
            try:
                vals[k] = int(v.strip().split()[0]) * 1024
            except Exception:
                pass
    return int(vals.get("MemTotal", 0)), int(vals.get("MemAvailable", 0))


def _read_psi_memory() -> float:
    try:
        text = Path("/proc/pressure/memory").read_text()
    except Exception:
        return 0.0
    for line in text.splitlines():
        if line.startswith("some "):
            for tok in line.split():
                if tok.startswith("avg10="):
                    try:
                        return float(tok.split("=", 1)[1])
                    except Exception:
                        return 0.0
    return 0.0


def _read_cgroup_mem(path: Path) -> Tuple[int, int]:
    cur = peak = 0
    try:
        cur = int((path / "memory.current").read_text().strip())
    except Exception:
        pass
    try:
        peak = int((path / "memory.peak").read_text().strip())
    except Exception:
        pass
    return cur, peak


def _container_cgroup_path(container_name: str) -> Optional[Path]:
    try:
        r = subprocess.run(
            ["docker", "inspect", "-f", "{{.State.Pid}}", container_name],
            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True, timeout=5)
        if r.returncode != 0:
            return None
        pid = int(r.stdout.strip())
        if pid <= 0:
            return None
        text = Path(f"/proc/{pid}/cgroup").read_text()
        for line in text.splitlines():
            if line.startswith("0::/"):
                return Path("/sys/fs/cgroup") / line[4:].strip().lstrip("/")
    except Exception:
        return None
    return None


def _sudo_bash(script: str, timeout: float = 10.0) -> subprocess.CompletedProcess:
    return subprocess.run(["sudo", "-n", "bash", "-c", script],
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                          text=True, timeout=timeout)


TASKS_CGROUP_REL = "exp.slice/tasks"
TASKS_CGROUP_ROOT = Path("/sys/fs/cgroup") / TASKS_CGROUP_REL


def ensure_tasks_cgroup_root() -> None:
    if not TASKS_CGROUP_ROOT.is_dir():
        r = _sudo_bash(f"mkdir -p /sys/fs/cgroup/{TASKS_CGROUP_REL}")
        if r.returncode != 0:
            raise RuntimeError(f"cannot create {TASKS_CGROUP_ROOT}: {r.stderr.strip()}")
    # The intermediate tasks cgroup must delegate the memory controller so each
    # child task cgroup gets its own memory.current/memory.peak accounting.
    r = _sudo_bash(
        f"echo +memory > /sys/fs/cgroup/{TASKS_CGROUP_REL}/cgroup.subtree_control")
    if r.returncode != 0:
        # If it is already enabled the write may fail harmlessly on some kernels;
        # verify the file actually advertises memory before raising.
        try:
            enabled = "memory" in (TASKS_CGROUP_ROOT / "cgroup.subtree_control").read_text().split()
        except Exception:
            enabled = False
        if not enabled:
            raise RuntimeError(f"cannot enable memory controller on {TASKS_CGROUP_ROOT}: "
                               f"{r.stderr.strip()}")


def make_task_cgroup(task_id: str) -> Tuple[str, Path]:
    ensure_tasks_cgroup_root()
    rel = f"{TASKS_CGROUP_REL}/{task_id}"
    path = Path("/sys/fs/cgroup") / rel
    r = _sudo_bash(f"mkdir -p /sys/fs/cgroup/{rel}")
    if r.returncode != 0:
        raise RuntimeError(f"cannot create task cgroup {rel}: {r.stderr.strip()}")
    return rel, path


def cleanup_task_cgroup(rel: Optional[str]) -> None:
    if not rel:
        return
    # Kill any escaped descendants in this task cgroup, then remove it.
    _sudo_bash(
        f"cg=/sys/fs/cgroup/{rel}; [ -d \"$cg\" ] || exit 0; "
        f"if [ -s \"$cg/cgroup.procs\" ]; then echo 1 > \"$cg/cgroup.kill\" 2>/dev/null || true; fi; "
        f"rmdir \"$cg\" 2>/dev/null || true")


# ---------------------------------------------------------------------------
# Active task state / scheduler
# ---------------------------------------------------------------------------
@dataclass
class ActiveTask:
    task: Task
    slot: int
    proc: subprocess.Popen
    host_rel: str
    host_path: Path
    out: Path
    predicted: int
    started: float
    admission_reason: str
    container_cgroup: Optional[Path] = None
    container_name: str = ""
    host_peak: int = 0
    container_peak: int = 0
    current_bytes: int = 0
    observed_peak: int = 0
    observed_peak_time: float = 0.0
    sample_count: int = 0
    over_predicted: bool = False
    last_container_probe: float = 0.0
    stdout_path: Optional[Path] = None
    stderr_path: Optional[Path] = None


class Scheduler:
    def __init__(self, config: AdaptiveConfig, *, plan_only: bool = False):
        self.config = config
        self.plan_only = plan_only
        self.predictor = MemoryPredictor(
            HISTORY_PATH,
            safety_factor=config.safety_factor,
            unseen_reducer_factor=config.unseen_reducer_factor,
            unknown_prior_bytes=config.unknown_prior_bytes,
            heavy_prior_bytes=config.heavy_prior_bytes,
            heavy_entries=config.heavy_entries,
        )
        self.policy = AdmissionPolicy(config, self.predictor)
        self.slots: queue.Queue[int] = queue.Queue()
        for i in range(config.max_workers):
            self.slots.put(i)
        self.groups: List[TaskGroup] = []
        self.active: Dict[str, ActiveTask] = {}
        self.bootstrap_launches = 0
        self.ramp_gate_until = 0.0
        self.stop_requested = False
        self.launch_counter = 0
        self.log_path = TASKS_DIR / "adaptive_scheduler.log"

    def _group_key(self, task: Task):
        return (task.entry,) if self.config.serialize_by_entry else task.group_key

    # -- plan -------------------------------------------------------------
    def prepare(self, tasks: List[Task]) -> dict:
        remaining: List[Task] = []
        skipped = 0
        skipped_by_source: Dict[str, int] = {}
        for t in tasks:
            if existing_result(t) is not None:
                skipped += 1
                skipped_by_source[t.source] = skipped_by_source.get(t.source, 0) + 1
            else:
                remaining.append(t)
        self.groups = build_groups(remaining, self._group_key)
        return {
            "tasks_total": len(tasks),
            "tasks_remaining": len(remaining),
            "tasks_skipped_existing": skipped,
            "skipped_by_source": skipped_by_source,
            "groups_remaining": len(self.groups),
            "tasks_by_source": {
                "cdd": sum(1 for t in tasks if t.source == "cdd"),
                "wdd": sum(1 for t in tasks if t.source == "wdd"),
            },
            "remaining_by_source": {
                "cdd": sum(1 for t in remaining if t.source == "cdd"),
                "wdd": sum(1 for t in remaining if t.source == "wdd"),
            },
            "entries": len({t.entry for t in tasks}),
            "first": tasks[0].label if tasks else None,
            "last": tasks[-1].label if tasks else None,
            "debug_last_entries": [t.entry for t in tasks[-12:]],
        }

    def log(self, msg: str) -> None:
        # Launcher redirects stdout/stderr to adaptive_scheduler.log; do not
        # append to the same file here (that duplicated every log line).
        line = f"{datetime.datetime.now().isoformat(timespec='seconds')} {msg}"
        print(line, flush=True)

    # -- memory -----------------------------------------------------------
    def sample_active(self, now: float) -> None:
        for a in list(self.active.values()):
            hcur, hpeak = _read_cgroup_mem(a.host_path)
            a.host_peak = max(a.host_peak, hpeak, hcur)
            if not a.container_cgroup and a.out:
                state = a.out / ".pool.state"
                if state.is_file():
                    try:
                        name = state.read_text().strip().splitlines()[0].strip()
                    except Exception:
                        name = ""
                    if name:
                        a.container_name = name
                    if a.container_name and (now - a.last_container_probe >= 2.0):
                        a.last_container_probe = now
                        cg = _container_cgroup_path(a.container_name)
                        if cg is not None and cg.is_dir():
                            a.container_cgroup = cg
            ccur = cpeak = 0
            if a.container_cgroup is not None:
                ccur, cpeak = _read_cgroup_mem(a.container_cgroup)
                a.container_peak = max(a.container_peak, cpeak, ccur)
            a.current_bytes = hcur + ccur
            sum_peak = max(a.current_bytes, a.host_peak + a.container_peak)
            if sum_peak > a.observed_peak:
                a.observed_peak = sum_peak
                a.observed_peak_time = max(0.0, now - a.started)
            a.sample_count += 1
            if a.predicted > 0 and a.current_bytes > a.predicted:
                # Recalibrate a running task upward when it exceeds the initial
                # estimate; this feeds the growth reserve immediately instead of
                # wedging the ramp gate forever on a stale low prediction.
                old_pred = a.predicted
                a.predicted = max(a.predicted,
                                  int(a.current_bytes * self.config.safety_factor))
                if not a.over_predicted:
                    self.log(f"RECALIBRATE task={a.task.label} "
                             f"predicted {old_pred} -> {a.predicted} "
                             f"current={a.current_bytes}")
                a.over_predicted = True

    # -- launch -----------------------------------------------------------
    def _task_out_dir(self, task: Task) -> Path:
        root = CDD_RUN_ROOT if task.source == "cdd" else WDD_RUN_ROOT
        return root / task.entry / task.reducer / f"r{task.repeat}"

    def _safe_name(self, s: str) -> str:
        return "".join(c if c.isalnum() or c in "-_." else "_" for c in s)[:64]

    def _archive_partial(self, out: Path) -> Optional[str]:
        if out.exists() and any(out.iterdir()):
            stamp = datetime.datetime.now().strftime("%Y%m%d_%H%M%S_%f")
            archive = out.parent / f"{out.name}.abandoned_{stamp}"
            shutil.move(str(out), str(archive))
            return str(archive)
        return None

    def _build_cmd_env(self, task: Task, slot: int, out: Path):
        oracle_cpu = self.config.oracle_cpu_base + slot
        reducer_cpu = self.config.reducer_cpu_base + slot
        adapter = ADAPTER_CDD if task.source == "cdd" else ADAPTER_WDD
        timeout = 0.0 if task.source == "cdd" else float(
            os.environ.get("REDUCER_TIMEOUT", "0") or 0)
        cache_enabled = os.environ.get("CACHE_ENABLED", "1") == "1"
        cache_db = os.environ.get("CACHE_DB", str(DATA / "cache_pilot" / "oracle_cache_v2.sqlite"))
        cache_mode = os.environ.get("CACHE_MODE", "warm")
        cache_run_id = f"{task.entry}/{task.reducer}/r{task.repeat}"
        adapter_args = ["--entry", task.edir, "--reducer", task.reducer,
                        "--timeout", str(0 if task.source == "cdd" else timeout),
                        "--out", str(out)]
        if cache_enabled:
            base = [sys.executable, str(CACHE_WRAPPER),
                    "--adapter", str(adapter),
                    "--cache-db", str(cache_db),
                    "--cache-mode", str(cache_mode),
                    "--cache-events", str(out / "cache_events.jsonl"),
                    "--cache-tool", task.reducer,
                    "--cache-run-id", cache_run_id,
                    "--cache-fail-policy", "closed"] + adapter_args
        else:
            base = [sys.executable, str(adapter)] + adapter_args
        cmd = ["taskset", "-c", str(reducer_cpu)] + base
        env = os.environ.copy()
        env.update({
            "OMP_NUM_THREADS": "1", "OPENBLAS_NUM_THREADS": "1",
            "MKL_NUM_THREADS": "1", "NUMEXPR_NUM_THREADS": "1",
            "VECLIB_MAXIMUM_THREADS": "1",
            "JAVA_HOME": "/usr/lib/jvm/java-21-openjdk-amd64",
            "PATH": "/usr/lib/jvm/java-21-openjdk-amd64/bin:" + env.get("PATH", ""),
            "PREDICT_CPUS": os.environ.get("PREDICT_CPUS", "1"),
            "PREDICT_CPUSET": str(oracle_cpu),
            "PREDICT_CGROUP_PARENT": os.environ.get("PREDICT_CGROUP_PARENT", "exp.slice"),
            "PREDICT_SERIAL_ORACLE": os.environ.get("PREDICT_SERIAL_ORACLE", "1"),
        })
        return cmd, env

    def launch(self, group: TaskGroup, task: Task, now: float) -> ActiveTask:
        slot = self.slots.get_nowait()
        oracle_cpu = self.config.oracle_cpu_base + slot
        reducer_cpu = self.config.reducer_cpu_base + slot
        out = self._task_out_dir(task)
        archived = self._archive_partial(out)
        out.mkdir(parents=True, exist_ok=True)
        self.launch_counter += 1
        cg_name = f"t{os.getpid()}_{self.launch_counter}_{self._safe_name(task.entry)}_{self._safe_name(task.reducer)}_r{task.repeat}"
        host_rel, host_path = make_task_cgroup(cg_name)
        cmd, env = self._build_cmd_env(task, slot, out)
        env_json = json.dumps(env)
        sudo_cmd = ["sudo", "-n", sys.executable, str(HELPER),
                    "--cgroup", host_rel,
                    "--uid", str(os.getuid()), "--gid", str(os.getgid()),
                    "--cpu", str(reducer_cpu),
                    "--cwd", str(DATA / "tools" / "adapters"),
                    "--env-json", env_json, "--"] + cmd
        stdout_path = out / "adapter.stdout"
        stderr_path = out / "adapter.stderr"
        pred = self.predictor.predict(task).peak_bytes
        fo = open(stdout_path, "w")
        fe = open(stderr_path, "w")
        try:
            proc = subprocess.Popen(sudo_cmd, stdout=fo, stderr=fe,
                                    stdin=subprocess.DEVNULL, start_new_session=True)
        except Exception:
            fo.close(); fe.close()
            cleanup_task_cgroup(host_rel)
            self.slots.put(slot)
            raise
        finally:
            try:
                fo.close(); fe.close()
            except Exception:
                pass
        active = ActiveTask(task=task, slot=slot, proc=proc, host_rel=host_rel,
                            host_path=host_path, out=out, predicted=pred,
                            started=now, admission_reason="", stdout_path=stdout_path,
                            stderr_path=stderr_path)
        self.active[task.label] = active
        group.active = True
        group.started += 1
        self.bootstrap_launches += 1
        if self.bootstrap_launches == self.config.initial_workers:
            self.ramp_gate_until = now + self.config.ramp_observe_seconds
        elif self.bootstrap_launches > self.config.initial_workers:
            self.ramp_gate_until = now + self.config.ramp_observe_seconds
        self.log(f"LAUNCH slot={slot} oracle_cpu={oracle_cpu} reducer_cpu={reducer_cpu} "
                 f"task={task.label} predicted={pred} bootstrap={self.bootstrap_launches} "
                 f"archived={archived} cgroup={host_rel}")
        return active

    # -- reap / accounting ------------------------------------------------
    def _cache_metrics(self, out: Path) -> dict:
        hits = misses = 0
        hit_ns = miss_ns = 0
        p = out / "cache_events.jsonl"
        if p.is_file():
            for line in p.read_text(errors="replace").splitlines():
                try:
                    e = json.loads(line)
                except Exception:
                    continue
                if e.get("event") == "hit":
                    hits += 1
                    hit_ns += int(e.get("stored_miss_ns", 0) or 0)
                elif e.get("event") == "miss":
                    misses += 1
                    miss_ns += int(e.get("oracle_ns", 0) or 0)
        rp = out / "result.json"
        wall = None
        if rp.is_file():
            try:
                wall = json.loads(rp.read_text()).get("wall_seconds")
            except Exception:
                pass
        est = None if wall is None else round(wall + hit_ns / 1e9, 3)
        return {"cache_hits": hits, "cache_misses": misses,
                "cache_hit_stored_seconds": round(hit_ns / 1e9, 3),
                "cache_estimated_cold_wall_seconds": est,
                "cache_estimated_saved_seconds": round(hit_ns / 1e9, 3),
                "cache_miss_oracle_seconds": round(miss_ns / 1e9, 3)}

    def _finish(self, a: ActiveTask, now: float) -> None:
        task = a.task
        self.sample_active(now)
        rc = a.proc.returncode
        elapsed = round(now - a.started, 3)
        out = a.out
        resfile = out / "result.json"
        # Final host/task peak; Docker container may already be removed.
        hcur, hpeak = _read_cgroup_mem(a.host_path)
        a.host_peak = max(a.host_peak, hpeak, hcur)
        if a.container_cgroup is not None and a.container_cgroup.is_dir():
            ccur, cpeak = _read_cgroup_mem(a.container_cgroup)
            a.container_peak = max(a.container_peak, cpeak, ccur)
        peak = max(a.observed_peak, a.host_peak + a.container_peak)
        # Summary compatible with the existing runner JSONL ledgers.
        summary = {
            "entry": task.entry, "language": task.language,
            "reducer": task.reducer, "repeat": task.repeat,
            "status": "finished", "wrapper_rc": rc,
            "elapsed_s": elapsed, "out": str(out),
            "result_path": str(resfile),
            "memory_predicted_bytes": a.predicted,
            "memory_host_peak_bytes": a.host_peak,
            "memory_container_peak_bytes": a.container_peak,
            "memory_peak_bytes": peak,
            "memory_peak_time_s": round(a.observed_peak_time, 3),
            "memory_samples": a.sample_count,
            "memory_over_predicted": a.over_predicted,
        }
        if task.source == "cdd":
            summary.update({"experiment": task.experiment, "used_by": task.used_by})
        else:
            summary.update({"group": task.group})
        if resfile.is_file():
            try:
                r = json.loads(resfile.read_text())
                summary.update({k: r.get(k) for k in (
                    "status", "original_tokens", "reduced_tokens", "queries",
                    "wall_seconds", "verification_exit_code", "returncode",
                    "timed_out", "input_form")})
            except Exception as e:
                summary["result_parse_error"] = str(e)
        cache_enabled = os.environ.get("CACHE_ENABLED", "1") == "1"
        if cache_enabled:
            cm = self._cache_metrics(out)
            summary.update(cm)
            try:
                (out / "cache_metrics.json").write_text(json.dumps(cm, indent=2))
            except Exception:
                pass
        mem_meta = {
            "task": task.label, "predicted_peak_bytes": a.predicted,
            "host_peak_bytes": a.host_peak,
            "container_peak_bytes": a.container_peak,
            "peak_bytes": peak, "peak_time_s": round(a.observed_peak_time, 3),
            "samples": a.sample_count, "over_predicted": a.over_predicted,
            "admission_ts": a.started, "finished_ts": now,
        }
        try:
            (out / "task_memory.json").write_text(json.dumps(mem_meta, indent=2))
        except Exception:
            pass
        if resfile.is_file():
            # Only tasks that actually reached a result are valid memory-history
            # samples.  Startup/infra failures (e.g. docker permission errors)
            # must not poison later peak predictions with tiny partial peaks.
            self.predictor.record(task, peak)
        # Append to the same per-source result ledger as the original runner.
        log_path = (CDD_RUN_ROOT if task.source == "cdd" else WDD_RUN_ROOT) / (
            "task_results_full.jsonl" if task.source == "cdd" else "task_results.jsonl")
        try:
            log_path.parent.mkdir(parents=True, exist_ok=True)
            with log_path.open("a") as f:
                f.write(json.dumps(summary, ensure_ascii=False) + "\n")
        except Exception as e:
            self.log(f"WARN cannot append {log_path}: {e}")
        self.log(f"FINISH task={task.label} status={summary.get('status')} "
                 f"rc={rc} elapsed={elapsed}s peak={peak} predicted={a.predicted} "
                 f"over={a.over_predicted} samples={a.sample_count}")
        cleanup_task_cgroup(a.host_rel)
        self.slots.put(a.slot)
        self.active.pop(task.label, None)

    def reap(self, now: float) -> None:
        for a in list(self.active.values()):
            rc = a.proc.poll()
            if rc is not None:
                self._finish(a, now)

    # -- scheduling loop --------------------------------------------------
    def _active_usages(self) -> Tuple[List[Task], Dict[int, ActiveUsage], List[Tuple[str, str, str]]]:
        tasks = [a.task for a in self.active.values()]
        usages: Dict[int, ActiveUsage] = {}
        for a in self.active.values():
            usages[a.task.index] = ActiveUsage(
                predicted_bytes=a.predicted, current_bytes=a.current_bytes,
                observed_peak_bytes=a.observed_peak,
                over_predicted=a.over_predicted)
        group_keys = [self._group_key(t) for t in tasks]
        return tasks, usages, group_keys

    def try_launch(self, now: float) -> None:
        if self.stop_requested:
            return
        while not self.slots.empty():
            mem_total, mem_avail = _read_meminfo()
            psi = _read_psi_memory()
            active_tasks, usages, group_keys = self._active_usages()
            launched = False
            for g in self.groups:
                t = g.next_task()
                if t is None:
                    continue
                dec = self.policy.decide(
                    t, now=now, active_tasks=active_tasks,
                    active_usages=usages, active_group_keys=group_keys,
                    mem_available_bytes=mem_avail, psi_avg10=psi,
                    bootstrap_launches=self.bootstrap_launches,
                    ramp_gate_until=self.ramp_gate_until)
                if not dec.allowed:
                    continue
                # Re-check an external completion just before launch.
                ex = existing_result(t)
                if ex is not None:
                    g.advance()
                    continue
                a = self.launch(g, t, now)
                a.admission_reason = dec.reason
                self.log(f"ADMIT task={t.label} reason={dec.reason} "
                         f"predicted={dec.predicted_bytes} mem_avail={mem_avail} psi={psi}")
                launched = True
                break
            if not launched:
                break

    def done(self) -> bool:
        if self.active:
            return False
        return all(g.cursor >= len(g.tasks) for g in self.groups)

    def run(self) -> int:
        self.log(f"SCHEDULER_START max_workers={self.config.max_workers} "
                 f"initial={self.config.initial_workers} "
                 f"oracle={self.config.oracle_cpu_base}..{self.config.oracle_cpu_base + self.config.max_workers - 1} "
                 f"reducer={self.config.reducer_cpu_base}..{self.config.reducer_cpu_base + self.config.max_workers - 1} "
                 f"reserve={self.config.reserve_bytes} ramp_observe={self.config.ramp_observe_seconds}s")

        def _stop(signum, frame):
            self.stop_requested = True
            self.log(f"SIGNAL {signum}: stop launching; waiting for active tasks to finish")

        signal.signal(signal.SIGTERM, _stop)
        signal.signal(signal.SIGINT, _stop)
        while not self.done():
            now = time.time()
            self.sample_active(now)
            self.reap(now)
            if not self.stop_requested:
                self.try_launch(now)
            if self.done():
                break
            time.sleep(0.25)
        self.log("SCHEDULER_DONE active=" + str(len(self.active)))
        return 0 if not self.stop_requested else 2


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--plan-only", action="store_true")
    ns = ap.parse_args()
    cfg = _cfg_from_env()
    sched = Scheduler(cfg, plan_only=ns.plan_only)
    tasks = build_all_tasks()
    stats = sched.prepare(tasks)
    stats.update({
        "config": {
            "max_workers": cfg.max_workers, "initial_workers": cfg.initial_workers,
            "oracle_cpu_base": cfg.oracle_cpu_base, "reducer_cpu_base": cfg.reducer_cpu_base,
            "reserve_bytes": cfg.reserve_bytes, "safety_factor": cfg.safety_factor,
            "unknown_prior_bytes": cfg.unknown_prior_bytes,
            "heavy_prior_bytes": cfg.heavy_prior_bytes,
            "heavy_entries": sorted(cfg.heavy_entries),
            "ramp_observe_seconds": cfg.ramp_observe_seconds,
            "heavy_max_active": cfg.heavy_max_active,
            "unknown_max_active_per_entry": cfg.unknown_max_active_per_entry,
            "serialize_by_entry": cfg.serialize_by_entry,
        },
        "dataset_commit": subprocess.check_output(
            ["git", "-C", str(cdd_runner.DATASET.parent), "rev-parse", "HEAD"],
            text=True).strip(),
        "generated_at": datetime.datetime.now().isoformat(timespec="seconds"),
    })
    print(json.dumps(stats, ensure_ascii=False, indent=2), flush=True)
    if ns.plan_only:
        return 0
    # Persist adaptive manifest next to the scheduler logs.
    (TASKS_DIR / "adaptive_manifest.json").write_text(json.dumps(stats, indent=2))
    if not shutil.which("sudo"):
        raise SystemExit("sudo is required for per-task cgroups")
    # Refuse to launch if the old static cached runners are still alive.
    for pidfile in (TASKS_DIR / "cdd_probbd_cached_runner.pid",
                    TASKS_DIR / "wdd_sfc_cached_runner.pid"):
        if pidfile.is_file():
            try:
                pid = int(pidfile.read_text().strip())
                os.kill(pid, 0)
                raise SystemExit(f"old runner still alive ({pidfile}, pid={pid}); "
                                 "stop it before starting the adaptive scheduler")
            except ProcessLookupError:
                pass
            except ValueError:
                pass
    os.makedirs(HISTORY_PATH.parent, exist_ok=True)
    return sched.run()


if __name__ == "__main__":
    sys.exit(main())
