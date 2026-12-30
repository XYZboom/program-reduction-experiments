#!/usr/bin/env python3
"""Run the canonical CDD + ProbDD replication tasks on the frozen dataset entries.

Canonical dedup matrix:
  cdd_hdd_ddmin x1 (CDD), cdd_hdd_cdd x5 (CDD),
  probbd_hdd_ddmin x1 (ProbDD), probbd_hdd_probbd x5 (CDD;ProbDD),
  probbd_chisel_probbd x5 (ProbDD, C entries only).
Single-thread reducer processes, max 2 concurrent runs, resume-safe for ok results.
"""
import concurrent.futures, datetime, json, os, queue, shutil, subprocess, sys, threading, time
from pathlib import Path

DATA = Path(os.environ.get("EXPERIMENT_ROOT", str(Path(__file__).resolve().parent.parent))).expanduser().resolve()
ADAPTER = DATA / "tools" / "adapters" / "run_adapter.py"
CACHE_WRAPPER = DATA / "tools" / "cache_proxy" / "run_adapter_cached.py"
DATASET_ROOT = Path(os.environ.get("DATASET_ROOT", str(DATA / "program-reduction-dataset"))).expanduser().resolve()
DATASET = DATASET_ROOT / "datasets"
RUN_ROOT = Path(os.environ.get("RUN_ROOT", str(DATA / "replication_runs" / "cdd_probbd_raw")))
RESULT_LOG = RUN_ROOT / "task_results_full.jsonl"
TIMEOUT = 0.0  # no timeout; experiments run until reducer finishes
MAX_WORKERS = int(os.environ.get("MAX_WORKERS", "2"))
ENTRY_ORDER_FILE = Path(os.environ.get("ENTRY_ORDER_FILE", str(DATA / "replication_tasks" / "entry_order.txt")))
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

SPECS = [
    ("cdd_hdd_ddmin", 1, "CDD", "CDD"),
    ("cdd_hdd_cdd", 5, "CDD", "CDD"),
    ("probbd_hdd_ddmin", 1, "ProbDD", "ProbDD"),
    ("probbd_hdd_probbd", 5, "CDD/ProbDD", "CDD;ProbDD"),
]
C_EXTRA = [("probbd_chisel_probbd", 5, "ProbDD", "ProbDD")]


def entry_meta(p):
    m = json.load(open(p))
    return m["entry_id"], (m.get("language") or "").lower(), str(Path(p).parent)


def build_tasks():
    entries = []
    for p in sorted(DATASET.glob("*/*/metadata.json")):
        eid, lang, edir = entry_meta(p)
        entries.append((eid, lang, edir))
    order = []
    if ENTRY_ORDER_FILE.is_file():
        order = [line.strip() for line in ENTRY_ORDER_FILE.read_text().splitlines() if line.strip()]
    if order:
        rank = {eid: i for i, eid in enumerate(order)}
        ordered = sorted(entries, key=lambda x: (rank.get(x[0], len(order)), x[0]))
        missing = [x[0] for x in entries if x[0] not in rank]
        extra = [x for x in order if x not in {e[0] for e in entries}]
        print(f"ENTRY_ORDER loaded={len(order)} missing={missing} extra={extra}", flush=True)
    else:
        ordered = sorted(entries, key=lambda x: (0 if x[1] == "c" else 1, x[0]))
    tasks = []
    exclude = {x.strip() for x in os.environ.get("ENTRY_EXCLUDE", "").split(",") if x.strip()}
    if exclude:
        ordered = [x for x in ordered if x[0] not in exclude]
    defer = {x.strip() for x in os.environ.get("ENTRY_DEFER", "").split(",") if x.strip()}
    if defer:
        ordered = [x for x in ordered if x[0] not in defer] + [x for x in ordered if x[0] in defer]
    for eid, lang, edir in ordered:
        specs = list(SPECS) + (C_EXTRA if lang == "c" else [])
        for red, reps, experiment, used_by in specs:
            for i in range(1, reps + 1):
                tasks.append((eid, edir, lang, experiment, red, i, used_by))
    return tasks


def result_path(eid, reducer, rep):
    return RUN_ROOT / eid / reducer / f"r{rep}" / "result.json"


def find_reusable(eid, reducer, rep):
    p = result_path(eid, reducer, rep)
    if p.is_file():
        try:
            d = json.load(open(p))
            if d.get("status") == "ok":
                return p, d, "existing_ok"
        except Exception:
            pass
    if reducer == "probbd_hdd_probbd":
        # legacy duplicated CDD path may hold a valid canonical ProbDD result
        alt = RUN_ROOT / eid / "cdd_hdd_probbd" / f"r{rep}" / "result.json"
        if alt.is_file():
            try:
                d = json.load(open(alt))
                if d.get("status") == "ok":
                    return alt, d, "legacy_cdd_hdd_probbd_ok"
            except Exception:
                pass
    return None, None, None


def run_one(task):
    eid, edir, lang, experiment, reducer, rep, used_by = task
    oldp, oldd, why = find_reusable(eid, reducer, rep)
    if oldp is not None:
        return {"entry": eid, "language": lang, "experiment": experiment,
                "reducer": reducer, "repeat": rep, "used_by": used_by,
                "status": "skipped_existing_ok", "existing_status": oldd.get("status"),
                "result_path": str(oldp), "reuse": why}
    out = RUN_ROOT / eid / reducer / f"r{rep}"
    archived_from = None
    if out.exists() and any(out.iterdir()):
        stamp = datetime.datetime.now().strftime("%Y%m%d_%H%M%S_%f")
        archive = out.parent / f"{out.name}.abandoned_{stamp}"
        shutil.move(str(out), str(archive))
        archived_from = str(archive)
    out.mkdir(parents=True, exist_ok=True)
    slot = _slot() if CACHE_ENABLED else 0
    adapter_args = ["--entry", edir, "--reducer", reducer,
                    "--timeout", "0", "--out", str(out)]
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
    env.update({"OMP_NUM_THREADS": "1", "OPENBLAS_NUM_THREADS": "1",
                "MKL_NUM_THREADS": "1", "NUMEXPR_NUM_THREADS": "1",
                "VECLIB_MAXIMUM_THREADS": "1"})
    java_home = "/usr/lib/jvm/java-21-openjdk-amd64"
    env["JAVA_HOME"] = java_home
    env["PATH"] = java_home + "/bin:" + env.get("PATH", "")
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
            p = subprocess.run(cmd, cwd=str(DATA / "tools" / "adapters"),
                               stdout=fo, stderr=fe, env=env,
                               timeout=None)
        rc = p.returncode
    except subprocess.TimeoutExpired:
        rc = 124
        timed_out = True
    except Exception as e:
        rc = 125
        with open(stderr_path, "a") as fe:
            fe.write(f"\nrunner exception: {e}\n")
    elapsed = round(time.time() - t0, 3)
    resfile = out / "result.json"
    summary = {"entry": eid, "language": lang, "experiment": experiment,
               "reducer": reducer, "repeat": rep, "used_by": used_by,
               "status": "wrapper_timeout" if timed_out else "finished",
               "wrapper_rc": rc, "elapsed_s": elapsed, "out": str(out),
               "result_path": str(resfile), "archived_from": archived_from}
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
            "tasks": len(tasks), "timeout_s": None, "max_workers": MAX_WORKERS,
            "scope": f"all {len({t[0] for t in tasks})} entries, canonical dedup matrix",
            "reducers": [r for r, _, _, _ in SPECS + C_EXTRA]}
    (RUN_ROOT / "manifest_full.json").write_text(json.dumps(meta, indent=2))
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
                key = s.get("status")
                counts[key] = counts.get(key, 0) + 1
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
