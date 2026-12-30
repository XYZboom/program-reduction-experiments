#!/usr/bin/env python3
"""Run the WDD + SFC replication tasks on the frozen C/C++ dataset entries.

Follows the same protocol as the CDD/ProbDD runner: frozen dataset snapshot,
single-thread reducer processes, unique output dirs, resume-safe (existing
result.json skipped), failures/timeouts recorded in task_results.jsonl.
"""
import concurrent.futures, datetime, json, os, queue, shutil, subprocess, sys, threading, time
from pathlib import Path

DATA = Path(os.environ.get("EXPERIMENT_ROOT", str(Path(__file__).resolve().parent.parent))).expanduser().resolve()
ADAPTER = DATA / "tools" / "adapters_wdd" / "run_adapter.py"
CACHE_WRAPPER = DATA / "tools" / "cache_proxy" / "run_adapter_cached.py"
DATASET_ROOT = Path(os.environ.get("DATASET_ROOT", str(DATA / "program-reduction-dataset"))).expanduser().resolve()
DATASET = DATASET_ROOT / "datasets"
RUN_ROOT = Path(os.environ.get("RUN_ROOT", str(DATA / "replication_runs" / "wdd_sfc_unified")))
RESULT_LOG = RUN_ROOT / os.environ.get("RESULT_LOG_NAME", "task_results.jsonl")
MANIFEST_NAME = os.environ.get("MANIFEST_NAME", "manifest.json")
TIMEOUT = float(os.environ.get("REDUCER_TIMEOUT", "0") or 0)
MAX_WORKERS = int(os.environ.get("MAX_WORKERS", "8"))
CACHE_ENABLED = os.environ.get("CACHE_ENABLED", "0") == "1"
CACHE_DB = Path(os.environ.get("CACHE_DB", str(DATA / "cache_pilot" / "oracle_cache_v2.sqlite")))
CACHE_MODE = os.environ.get("CACHE_MODE", "warm")
SLOT_BASE = int(os.environ.get("SLOT_BASE", "0"))
ORACLE_CPU_BASE = int(os.environ.get("ORACLE_CPU_BASE", "8"))
REDUCER_CPU_BASE = int(os.environ.get("REDUCER_CPU_BASE", "12"))
CGROUP_PARENT = os.environ.get("PREDICT_CGROUP_PARENT", "exp.slice")
_SLOT_POOL = queue.Queue()
for _i in range(MAX_WORKERS):
    _SLOT_POOL.put(SLOT_BASE + _i)
_SLOT_LOCAL = threading.local()


def _slot():
    if not hasattr(_SLOT_LOCAL, "slot"):
        _SLOT_LOCAL.slot = _SLOT_POOL.get()
    return _SLOT_LOCAL.slot


def _cache_metrics(out):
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
ENTRY_FILTER = {x.strip() for x in os.environ.get("ENTRY_FILTER", "").split(",") if x.strip()}
ENTRY_ORDER = [
    "gcc-72845", "gcc-111059", "rust-160242", "javac-8242022",
    "rust-164141", "gcc-69459", "go-76950", "gcc-98753",
    "checkerframework-689", "ecj-177", "clang-25650", "rust-166712",
    "rust-162109", "checkerframework-1838", "kotlin-71369", "rust-162124",
    "rust-159116", "rust-72837", "rust-159894", "rust-161913",
    "javac-8280873", "clang-23086", "go-59432", "rust-151088",
    "kotlin-13555", "clang-59152", "checkerframework-691", "rust-166566",
    "rust-162245", "checkerframework-6430", "clang-140584",
    "javac-8319461", "clang-55798", "checkerframework-6566", "ecj-5567",
]

BASELINE_REDUCERS = [
    ("perses_baseline", 1),
    ("hdd_baseline", 1),
    ("vulcan_baseline", 1),
]
WDD_REDUCERS = [
    ("wdd_perses_wdd", 1),
    ("wdd_perses_probdd", 5),
    ("wdd_perses_wprobdd", 5),
    ("wdd_hdd_wdd", 1),
    ("wdd_hdd_wprobdd", 5),
]
SFC_REDUCERS = [
    ("sfc_perses_proteus", 1),
    ("sfc_vulcan_proteus", 1),
]

def entry_meta(p):
    m = json.load(open(p))
    return m["entry_id"], (m.get("language") or "c").lower(), str(Path(p).parent)


def build_tasks():
    entries = {}
    for p in sorted(DATASET.glob("*/*/metadata.json")):
        eid, lang, edir = entry_meta(p)
        entries[eid] = (lang, edir)
    if ENTRY_FILTER:
        entries = {k: v for k, v in entries.items() if k in ENTRY_FILTER}
    exclude = {x.strip() for x in os.environ.get("ENTRY_EXCLUDE", "").split(",") if x.strip()}
    if exclude:
        entries = {k: v for k, v in entries.items() if k not in exclude}
    rank = {eid: i for i, eid in enumerate(ENTRY_ORDER)}
    ordered = sorted(entries.items(), key=lambda kv: (rank.get(kv[0], len(rank)), kv[0]))
    defer = {x.strip() for x in os.environ.get("ENTRY_DEFER", "").split(",") if x.strip()}
    if defer:
        ordered = [x for x in ordered if x[0] not in defer] + [x for x in ordered if x[0] in defer]
    tasks = []
    for eid, (lang, edir) in ordered:
        for red, reps in BASELINE_REDUCERS:
            for i in range(1, reps + 1):
                tasks.append((eid, edir, lang, "baseline", red, i))
        for red, reps in WDD_REDUCERS:
            for i in range(1, reps + 1):
                tasks.append((eid, edir, lang, "wdd", red, i))
        for red, reps in SFC_REDUCERS:
            for i in range(1, reps + 1):
                tasks.append((eid, edir, lang, "sfc", red, i))
    return tasks


def run_one(task):
    eid, edir, lang, group, reducer, rep = task
    out = RUN_ROOT / eid / reducer / f"r{rep}"
    resfile = out / "result.json"
    if resfile.is_file():
        try:
            old = json.load(open(resfile))
            return {"entry": eid, "language": lang, "group": group, "reducer": reducer,
                    "repeat": rep, "status": "skipped_existing", "existing_status": old.get("status")}
        except Exception:
            pass
    if out.exists() and any(out.iterdir()):
        stamp = datetime.datetime.now().strftime("%Y%m%d_%H%M%S_%f")
        shutil.move(str(out), str(out.parent / f"{out.name}.abandoned_{stamp}"))
    out.mkdir(parents=True, exist_ok=True)
    slot = _slot() if CACHE_ENABLED else 0
    adapter_args = ["--entry", edir, "--reducer", reducer,
                    "--timeout", str(TIMEOUT), "--out", str(out)]
    if CACHE_ENABLED:
        cmd = [sys.executable, str(CACHE_WRAPPER),
               "--adapter", str(ADAPTER),
               "--cache-db", str(CACHE_DB),
               "--cache-mode", CACHE_MODE,
               "--cache-events", str(out / "cache_events.jsonl"),
               "--cache-tool", reducer,
               "--cache-run-id", f"{eid}/{reducer}/r{rep}",
               "--cache-fail-policy", "closed"] + adapter_args
    else:
        cmd = [sys.executable, str(ADAPTER)] + adapter_args
    env = os.environ.copy()
    env.update({"JAVA_HOME": "/usr/lib/jvm/java-21-openjdk-amd64",
                "PATH": "/usr/lib/jvm/java-21-openjdk-amd64/bin:" + env.get("PATH", ""),
                "OMP_NUM_THREADS": "1", "OPENBLAS_NUM_THREADS": "1",
                "MKL_NUM_THREADS": "1", "NUMEXPR_NUM_THREADS": "1",
                "VECLIB_MAXIMUM_THREADS": "1"})
    if CACHE_ENABLED:
        env.update({"PREDICT_CPUS": os.environ.get("PREDICT_CPUS", "1"),
                    "PREDICT_CPUSET": str(ORACLE_CPU_BASE + slot),
                    "PREDICT_CGROUP_PARENT": CGROUP_PARENT,
                    "PREDICT_SERIAL_ORACLE": os.environ.get("PREDICT_SERIAL_ORACLE", "0")})
        cmd = ["taskset", "-c", str(REDUCER_CPU_BASE + slot)] + cmd
    t0 = time.time()
    stdout_path = out / "adapter.stdout"
    stderr_path = out / "adapter.stderr"
    timed_out = False
    try:
        with open(stdout_path, "w") as fo, open(stderr_path, "w") as fe:
            wrapper_timeout = None if TIMEOUT <= 0 else TIMEOUT + 420
            p = subprocess.run(cmd, cwd=str(DATA / "tools" / "adapters"),
                               stdout=fo, stderr=fe, env=env,
                               timeout=wrapper_timeout)
        rc = p.returncode
    except subprocess.TimeoutExpired:
        rc = 124
        timed_out = True
    except Exception as e:
        rc = 125
        with open(stderr_path, "a") as fe:
            fe.write(f"\nrunner exception: {e}\n")
    elapsed = round(time.time() - t0, 3)
    summary = {"entry": eid, "language": lang, "group": group, "reducer": reducer,
               "repeat": rep, "status": "wrapper_timeout" if timed_out else "finished",
               "wrapper_rc": rc, "elapsed_s": elapsed, "out": str(out)}
    if resfile.is_file():
        try:
            r = json.load(open(resfile))
            summary.update({k: r.get(k) for k in ("status", "original_tokens", "reduced_tokens",
                                                  "queries", "wall_seconds", "verification_exit_code",
                                                  "returncode", "timed_out", "input_form")})
        except Exception as e:
            summary["result_parse_error"] = str(e)
    if CACHE_ENABLED:
        cm = _cache_metrics(out)
        summary.update(cm)
        try:
            (out / "cache_metrics.json").write_text(json.dumps(cm, indent=2))
        except Exception:
            pass
    return summary


def main():
    RUN_ROOT.mkdir(parents=True, exist_ok=True)
    tasks = build_tasks()
    meta = {"dataset_commit": subprocess.check_output(["git", "-C", str(DATASET.parent), "rev-parse", "HEAD"], text=True).strip(),
            "started": datetime.datetime.now().isoformat(timespec="seconds"),
            "tasks": len(tasks), "timeout_s": TIMEOUT, "max_workers": MAX_WORKERS,
            "reducers": [r for r, _ in BASELINE_REDUCERS + WDD_REDUCERS + SFC_REDUCERS]}
    (RUN_ROOT / MANIFEST_NAME).write_text(json.dumps(meta, indent=2))
    print("START", meta, flush=True)
    groups = []
    by_group = {}
    for t in tasks:
        key = (t[0], t[4])  # (entry, reducer): repeats of the same task must run serially
        if key not in by_group:
            by_group[key] = []
            groups.append(by_group[key])
        by_group[key].append(t)
    done = 0; counts = {}; lock = threading.Lock()

    def run_group(group):
        nonlocal done
        for t in group:
            s = run_one(t)
            with lock:
                done += 1
                counts[s.get("status")] = counts.get(s.get("status"), 0) + 1
                with open(RESULT_LOG, "a") as f:
                    f.write(json.dumps(s, ensure_ascii=False) + "\n")
                print(f"[{done}/{len(tasks)}] {s['entry']} {s['reducer']} r{s['repeat']} status={s.get('status')} elapsed={s.get('elapsed_s')}s", flush=True)

    with concurrent.futures.ThreadPoolExecutor(max_workers=MAX_WORKERS) as ex:
        futs = [ex.submit(run_group, g) for g in groups]
        for fut in concurrent.futures.as_completed(futs):
            fut.result()
    print("DONE counts=", counts, flush=True)


if __name__ == "__main__":
    main()
