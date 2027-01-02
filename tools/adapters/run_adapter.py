#!/usr/bin/env python3
"""Unified adapters for running WDD / CDD / ProbDD / SFC reducers on dataset entries.

The dataset entry is never modified.  A reducer only ever reduces the entry's
primary input file; the entry's own ``predict.sh`` is the oracle and handles
multi-file entries by overlaying the candidate onto the entry input tree.

Usage:
  python3 run_adapter.py  --entry $DATASET_ROOT/datasets/gcc/gcc-111059 \
      --reducer wdd_perses_wdd --timeout 300

Result is written to <out>/result.json (also printed as JSON on stdout).
"""

import argparse
import atexit
import hashlib
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "cache_proxy"))
try:
    from serial_predict import make_serial_entry
except Exception:
    make_serial_entry = None

HOME = Path.home()
ROOT = Path(os.environ.get("EXPERIMENT_ROOT", str(Path(__file__).resolve().parents[2]))).expanduser().resolve()
DATA = ROOT
TOOLS = Path(os.environ.get("REDUCER_TOOLS_DIR", str(DATA / "tools")))
ART = Path(os.environ.get("ARTIFACTS_DIR", str(DATA / "artifacts")))
GRAMMARS = Path(os.environ.get("GRAMMARS_DIR", str(DATA / "grammars")))
RUN_ROOT = Path(os.environ.get("ADAPTER_RUN_ROOT", str(DATA / "adapter_runs")))

PROBDD_TOOL = TOOLS / "probbd" / "picireny"
PROBDD_DDMIN_TOOL = TOOLS / "probbd" / "picireny-ddmin"
CHISEL_TOOL = TOOLS / "probbd" / "chisel"
CDD_TOOL = TOOLS / "cdd" / "picireny"
WDD_JAR = TOOLS / "wdd_patched" / "perses_deploy.jar"
WDD_TOKEN_JAR = TOOLS / "wdd_patched" / "token_counter_deploy.jar"
PERSES_ORIG_DIR = TOOLS / "perses_orig"
PERSES_ORIG_JAR = PERSES_ORIG_DIR / "perses_deploy.jar"
PERSES_ORIG_TOKEN_JAR = PERSES_ORIG_DIR / "token_counter_deploy.jar"
KOTLIN_EXT_JAR = TOOLS / "perses_orig" / "kotlin_language.jar"
KOTLIN_EXT_JAR_WDD = TOOLS / "wdd_patched" / "kotlin_language_oldapi.jar"
SFC_PERSES_JAR = TOOLS / "sfc_patched_fixed" / "atn_perses_main_deploy.jar"
SFC_PROTEUS_JAR = TOOLS / "sfc_patched_fixed" / "proteus_main_deploy.jar"
SFC_TOKEN_JAR = ART / "sfc" / "binaries" / "token_counter_deploy.jar"
ANTLR413 = HOME / ".antlerinator" / "antlr-4.13.1-complete.jar"
ANTLR49 = HOME / ".antlerinator" / "antlr-4.9-complete.jar"

# name -> (family, config)
REDUCERS = {
    # Unified canonical baselines from the Perses original artifact repository
    "perses_baseline": ("perses_orig", "perses"),
    "hdd_baseline": ("perses_orig", "pristine_hdd"),
    "vulcan_baseline": ("perses_orig", "vulcan"),
    # WDD artifact (java Perses-based)
    "wdd_perses_ddmin": ("wdd", "perses_ddmin"),
    "wdd_perses_wdd": ("wdd", "perses_wdd"),
    "wdd_perses_probdd": ("wdd", "perses_node_priority_with_prob_dd"),
    "wdd_perses_wprobdd": ("wdd", "perses_node_priority_with_weighted_prob_dd"),
    "wdd_hdd_ddmin": ("wdd", "pristine_hdd"),
    "wdd_hdd_wdd": ("wdd", "pristine_whdd"),
    "wdd_hdd_probdd": ("wdd", "prob_hdd"),
    "wdd_hdd_wprobdd": ("wdd", "weighted_prob_hdd"),
    # CDD artifact (picireny/ANTLR; C and C++)
    "cdd_hdd_ddmin": ("cdd", "ddmin"),
    "cdd_hdd_cdd": ("cdd", "cdd"),
    # ProbDD baseline for CDD comes from ProbDD original artifact (Rule 1)
    "cdd_hdd_probbd": ("probbd_hdd", "probbd"),
    # ProbDD original artifact
    "probbd_hdd_ddmin": ("probbd_hdd", "ddmin"),
    "probbd_hdd_probbd": ("probbd_hdd", "probbd"),
    "probbd_chisel_probbd": ("probbd_chisel", "probbd"),
    # SFC artifact (java Perses/Vulcan + proteus)
    "sfc_perses": ("sfc", "perses"),
    "sfc_vulcan": ("sfc", "vulcan"),
    "sfc_perses_proteus": ("sfc", "perses_proteus"),
    "sfc_vulcan_proteus": ("sfc", "vulcan_proteus"),
}


def sha256_file(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def read_entry(entry_dir):
    raw_entry_dir = Path(entry_dir)
    serial_choice = os.environ.get("PREDICT_SERIAL_ORACLE", "auto")
    if make_serial_entry and (serial_choice == "1" or
                              (serial_choice == "auto" and os.environ.get("PREDICT_CPUS", "2") == "1")):
        serial_root = Path(os.environ.get("PREDICT_SERIAL_DIR", "/tmp/predict_serial_entries"))
        serial_root.mkdir(parents=True, exist_ok=True)
        serial_dir = serial_root / f"{raw_entry_dir.name}.{os.getpid()}"
        if not serial_dir.exists():
            make_serial_entry(raw_entry_dir, serial_dir)
        entry_dir = serial_dir
    entry_dir = Path(entry_dir).resolve()
    meta_path = entry_dir / "metadata.json"
    if not meta_path.is_file():
        raise SystemExit(f"metadata.json not found: {meta_path}")
    meta = json.loads(meta_path.read_text())
    inp = meta.get("input", {})
    rt = inp.get("reduction_targets") or []
    primary_rel = inp.get("primary")
    if not primary_rel:
        if rt:
            primary_rel = rt[0]
        else:
            files = inp.get("files") or []
            if len(files) == 1:
                primary_rel = files[0]
            else:
                raise SystemExit(f"cannot determine primary input for {entry_dir}")
    primary = (entry_dir / primary_rel).resolve()
    if not primary.is_file():
        raise SystemExit(f"primary input not found: {primary}")
    # Reduction scope: every file that participates in reduction.  If the entry
    # explicitly lists reduction_targets, count all of them; otherwise the
    # primary is the only reduced file.  Support files are never included.
    targets = []
    target_rels = []
    for rel in rt:
        p = (entry_dir / rel).resolve()
        if p.is_file():
            targets.append(p)
            target_rels.append(rel)
    if not targets or primary not in targets:
        targets.insert(0, primary)
        target_rels.insert(0, primary_rel)
    real_predict = entry_dir / meta.get("entry_point", "predict.sh")
    if not real_predict.is_file():
        raise SystemExit(f"oracle script not found: {real_predict}")
    cache_wrapper = os.environ.get("CACHE_PREDICT")
    predict = Path(cache_wrapper) if cache_wrapper else real_predict
    if not predict.is_file():
        raise SystemExit(f"cache wrapper not found: {predict}")
    return {
        "dir": entry_dir,
        "meta": meta,
        "entry_id": meta.get("entry_id", entry_dir.name),
        "language": (meta.get("language") or "c").lower(),
        "source_language": (meta.get("source_language") or "").lower(),
        "defect_class": meta.get("defect_class") or meta.get("category") or "",
        "primary": primary,
        "primary_rel": primary_rel,
        "reduction_targets": targets,
        "reduction_target_rels": target_rels,
        "predict": predict,
        "real_predict": real_predict,
    }


def start_task_pool(entry, run_dir):
    """Start one persistent --init container for this task and point predict.sh's
    built-in pool mode (PREDICT_POOL_STATE / PREDICT_POOL_DIR) at it.

    A per-task container avoids the per-candidate container startup cost and
    avoids the fixed-container-0 contention of shared multi-container pools.
    """
    meta = entry.get("meta") or {}
    image = meta.get("image")
    if not image:
        raise RuntimeError(f"entry {entry['entry_id']} has no docker image in metadata")
    try:
        predict_text = entry["predict"].read_text(errors="ignore")
    except OSError:
        predict_text = ""
    pool_dir = run_dir / ".pool"
    if pool_dir.exists():
        shutil.rmtree(pool_dir, ignore_errors=True)
    pool_dir.mkdir(parents=True, exist_ok=True)
    os.chmod(pool_dir, 0o700)
    key = hashlib.sha256(str(run_dir.resolve()).encode()).hexdigest()[:12]
    name = f"cdd-pool-{entry['entry_id']}-{key}"
    subprocess.run(["docker", "rm", "-f", name],
                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    state_path = run_dir / ".pool.state"
    state_path.write_text(name + "\n")
    cpus = os.environ.get("PREDICT_CPUS", "2")
    cmd = [
        "docker", "run", "-d", "--name", name, "--init",
        "--network", "none",
        "--cap-drop", "ALL",
        "--security-opt", "seccomp=unconfined",
        "--security-opt", "no-new-privileges",
        "--user", f"{os.getuid()}:{os.getgid()}",
        "--volume", f"{pool_dir}:/results:rw",
        "--workdir", "/results",
        "--entrypoint", "/bin/bash",
        image, "--noprofile", "--norc", "-c", "exec sleep 86400",
    ]
    if cpus and float(cpus) > 0:
        cmd[2:2] = ["--cpus", str(cpus)]
    cpuset = os.environ.get("PREDICT_CPUSET", "")
    if cpuset:
        cmd[2:2] = ["--cpuset-cpus", cpuset]
    cgroup_parent = os.environ.get("PREDICT_CGROUP_PARENT", "")
    if cgroup_parent:
        cmd[2:2] = ["--cgroup-parent", cgroup_parent]
    p = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                       text=True, errors="replace")
    if p.returncode != 0:
        raise RuntimeError(f"failed to start pool container {name}: {p.stderr.strip()[-400:]}")
    os.environ["PREDICT_POOL_STATE"] = str(state_path)
    os.environ["PREDICT_POOL_DIR"] = str(pool_dir)
    def cleanup(name=name):
        subprocess.run(["docker", "rm", "-f", name],
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    atexit.register(cleanup)
    print(f"[pool] started {name} image={image} limits=none", file=sys.stderr, flush=True)
    return {"name": name, "state": str(state_path), "dir": str(pool_dir)}


CDD_GRAMMARS = DATA / "unknown_loc_bench" / "cdd_run" / "grammars"


def select_grammar(entry):
    lang = entry["language"]
    src_lang = entry["source_language"]
    if lang == "c":
        return {
            "files": [GRAMMARS / "C.g4"],
            "start": "compilationUnit",
            "antlr": ANTLR49,
            "parser": None,
        }
    if lang in ("c++", "cpp", "cxx"):
        if "20" in src_lang:
            return {
                "files": [GRAMMARS / "CPP20Lexer.g4", GRAMMARS / "CPP20Parser.g4"],
                "start": "start_",
                "antlr": ANTLR49,
                "parser": None,
            }
        return {
            "files": [GRAMMARS / "CPP14Lexer.g4", GRAMMARS / "CPP14Parser.g4", GRAMMARS / "CPP14ParserBase.java"],
            "start": "translationUnit",
            "antlr": ANTLR49,
            "parser": "java",
        }
    if lang == "java":
        return {
            "files": [CDD_GRAMMARS / "Java8Parser.g4", CDD_GRAMMARS / "Java8Lexer.g4"],
            "start": "compilationUnit",
            "antlr": ANTLR49,
            "parser": "java",
        }
    if lang == "go":
        return {
            "files": [CDD_GRAMMARS / "GoParser.g4", CDD_GRAMMARS / "GoLexer.g4", CDD_GRAMMARS / "GoParserBase.java"],
            "start": "sourceFile",
            "antlr": ANTLR49,
            "parser": "java",
        }
    if lang == "rust":
        return {
            "files": [CDD_GRAMMARS / "Rust.g4"],
            "start": "crate",
            "antlr": ANTLR49,
            "parser": "java",
        }
    if lang == "kotlin":
        return {
            "files": [CDD_GRAMMARS / "KotlinParser.g4", CDD_GRAMMARS / "KotlinLexer.g4", CDD_GRAMMARS / "UnicodeClasses.g4"],
            "start": "kotlinFile",
            "antlr": ANTLR49,
            "parser": "java",
        }
    raise SystemExit(f"unsupported language: {lang}")


def make_oracle_wrapper(path, predict, input_name, query_log, oracle_log):
    """Oracle wrapper used by every reducer.

    Accepts candidate as $1 when the reducer passes one (picireny), otherwise
    looks for the fixed input basename in the current directory (Perses and
    Chisel execute the oracle from a candidate directory without arguments).
    """
    content = f"""#!/usr/bin/env bash
set -u
PREDICT={json.dumps(str(predict))}
INPUT_NAME={json.dumps(input_name)}
QUERY_LOG={json.dumps(str(query_log))}
ORACLE_LOG={json.dumps(str(oracle_log))}
if [ "$#" -ge 1 ] && [ -f "$1" ]; then
  CAND="$1"
elif [ -f "$PWD/$INPUT_NAME" ]; then
  CAND="$PWD/$INPUT_NAME"
else
  CAND="$PWD/$INPUT_NAME"
fi
if [ ! -f "$CAND" ]; then
  echo "adapter oracle: candidate missing: $CAND" >&2
  exit 125
fi
printf '%s\\n' "$(date +%s%N)" >> "$QUERY_LOG"
"$PREDICT" "$CAND" >> "$ORACLE_LOG" 2>&1
exit $?
"""
    path = Path(path)
    path.write_text(content)
    path.chmod(0o755)
    return path


def run_process(cmd, cwd, timeout, stdout_path, stderr_path):
    start = time.monotonic()
    with open(stdout_path, "wb") as out, open(stderr_path, "wb") as err:
        proc = subprocess.Popen(
            cmd,
            cwd=str(cwd) if cwd else None,
            stdout=out,
            stderr=err,
            start_new_session=True,
        )
        try:
            rc = proc.wait(timeout=None if timeout is None or timeout <= 0 else timeout)
            timed_out = False
        except subprocess.TimeoutExpired:
            timed_out = True
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            rc = proc.wait()
    elapsed = time.monotonic() - start
    return {
        "cmd": [str(c) for c in cmd],
        "returncode": rc,
        "timed_out": timed_out,
        "seconds": elapsed,
        "stdout": str(stdout_path),
        "stderr": str(stderr_path),
    }


def count_queries(query_log):
    p = Path(query_log)
    if not p.exists():
        return 0
    # one line per oracle invocation
    return sum(1 for _ in p.open("rb"))


def token_count(jar, file_path, extra_args=None):
    cmd = ["java", "-jar", str(jar)]
    if extra_args:
        cmd.extend(extra_args)
    cmd.append(str(file_path))
    out = subprocess.run(
        cmd,
        check=False, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
        text=True, errors="replace",
    )
    lines = [ln.strip() for ln in out.stdout.splitlines() if ln.strip()]
    for ln in reversed(lines):
        if ln.isdigit():
            return int(ln)
    return None


def cl100k_tokens_files(paths):
    """Return cl100k_base token counts for every file in paths.

    Counts are cached by file content SHA-256 so repeated runs over multi-file
    projects do not re-tokenize unchanged files.  cl100k_base is used because
    reduction scopes can include source as well as project config/data files
    (e.g. Cargo.toml, go.mod, testdata) that the language-specific Perses
    token_counter cannot parse.
    """
    cache_dir = TOOLS / "adapters" / ".cl100k_cache"
    cache_dir.mkdir(parents=True, exist_ok=True)
    paths = [Path(p) for p in paths]
    counts = [None] * len(paths)
    missing = []  # (index, path, key)
    for i, p in enumerate(paths):
        key = sha256_file(p)
        cpath = cache_dir / f"{key}.json"
        if cpath.is_file():
            try:
                counts[i] = int(json.loads(cpath.read_text())["tokens"])
                continue
            except Exception:
                pass
        missing.append((i, p, key))
    if missing:
        script = (
            "import sys,json,tiktoken\n"
            "enc=tiktoken.get_encoding('cl100k_base')\n"
            "paths=json.load(sys.stdin)\n"
            "out=[]\n"
            "for p in paths:\n"
            "    b=open(p,'rb').read().decode('utf-8','replace')\n"
            "    out.append(len(enc.encode(b)))\n"
            "print(json.dumps(out))\n"
        )
        proc = subprocess.run(
            ["/usr/bin/python3", "-c", script],
            input=json.dumps([str(p) for _, p, _ in missing]),
            stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            text=True, check=False,
        )
        if proc.returncode != 0:
            raise RuntimeError(f"cl100k tokenizer failed: {proc.stderr[-1000:]}")
        vals = json.loads(proc.stdout.strip().splitlines()[-1])
        for (i, p, key), val in zip(missing, vals):
            counts[i] = int(val)
            cpath = cache_dir / f"{key}.json"
            tmp = cpath.with_suffix(".tmp")
            tmp.write_text(json.dumps({"tokens": int(val), "path": str(p)}))
            os.replace(tmp, cpath)
    return counts


def copy_reduced(src, dst_dir, dst_name=None):
    src = Path(src)
    if not src.is_file():
        return None
    dst_dir = Path(dst_dir)
    dst_dir.mkdir(parents=True, exist_ok=True)
    dst = dst_dir / (dst_name or src.name)
    shutil.copy2(src, dst)
    return dst


def run_wdd(entry, conf, run_dir, timeout):
    work = run_dir / "stage1"
    work.mkdir(parents=True, exist_ok=True)
    inp_dir = work / "input"
    inp_dir.mkdir(exist_ok=True)
    outcome = run_dir / "output"
    outcome.mkdir(exist_ok=True)
    query_log = run_dir / "queries.log"
    oracle_log = run_dir / "oracle.log"
    input_name = entry["primary"].name
    shutil.copy2(entry["primary"], inp_dir / input_name)
    wrapper = make_oracle_wrapper(inp_dir / "oracle.sh", entry["predict"], input_name, query_log, oracle_log)
    cmd = [
        "java", "-jar", str(WDD_JAR),
        "--alg", conf,
        "--query-caching", "FALSE",
        "--code-format", "ORIG_FORMAT",
        "--test-script", str(wrapper),
        "--input-file", str(inp_dir / input_name),
        "--output-dir", str(outcome),
        "--threads", "1",
    ]
    if entry["language"] == "kotlin" and KOTLIN_EXT_JAR_WDD.is_file():
        cmd.extend(["--language-ext-jars", str(KOTLIN_EXT_JAR_WDD)])
    proc = run_process(cmd, work, timeout, run_dir / "reducer.stdout", run_dir / "reducer.stderr")
    reduced = outcome / input_name
    return {
        "proc": proc,
        "reduced_src": reduced,
        "query_log": query_log,
        "tool_sha256": sha256_file(WDD_JAR),
        "artifact": "wdd",
    }


def run_perses_orig(entry, conf, run_dir, timeout):
    """Run canonical Perses baseline (Perses, HDD, Vulcan) from the Perses repo artifact."""
    work = run_dir / "stage1"
    work.mkdir(parents=True, exist_ok=True)
    inp_dir = work / "input"
    inp_dir.mkdir(exist_ok=True)
    outcome = run_dir / "output"
    outcome.mkdir(exist_ok=True)
    query_log = run_dir / "queries.log"
    oracle_log = run_dir / "oracle.log"
    input_name = entry["primary"].name
    shutil.copy2(entry["primary"], inp_dir / input_name)
    wrapper = make_oracle_wrapper(inp_dir / "oracle.sh", entry["predict"], input_name, query_log, oracle_log)
    cmd = [
        "java", "-jar", str(PERSES_ORIG_JAR),
        "--query-caching", "FALSE",
        "--code-format", "ORIG_FORMAT",
        "--test-script", str(wrapper),
        "--input-file", str(inp_dir / input_name),
        "--output-dir", str(outcome),
        "--threads", "1",
    ]
    if conf == "pristine_hdd":
        cmd.extend(["--alg", "pristine_hdd"])
    elif conf == "vulcan":
        cmd.extend(["--enable-vulcan", "true"])
    elif conf != "perses":
        raise SystemExit(f"unknown perses_orig config: {conf}")
    if entry["language"] == "kotlin" and KOTLIN_EXT_JAR.is_file():
        cmd.extend(["--language-ext-jars", str(KOTLIN_EXT_JAR)])
    proc = run_process(cmd, work, timeout, run_dir / "reducer.stdout", run_dir / "reducer.stderr")
    reduced = outcome / input_name
    if not reduced.is_file():
        cand = [p for p in outcome.iterdir() if p.is_file() and p.name != input_name]
        if len(cand) == 1:
            reduced = cand[0]
    return {
        "proc": proc,
        "reduced_src": reduced,
        "query_log": query_log,
        "tool_sha256": sha256_file(PERSES_ORIG_JAR),
        "artifact": "perses_orig",
    }


def run_cdd_picireny(entry, conf, run_dir, timeout):
    work = run_dir / "stage1"
    work.mkdir(parents=True, exist_ok=True)
    outcome = run_dir / "output"
    outcome.mkdir(exist_ok=True)
    query_log = run_dir / "queries.log"
    oracle_log = run_dir / "oracle.log"
    input_name = entry["primary"].name
    shutil.copy2(entry["primary"], work / input_name)
    wrapper = make_oracle_wrapper(work / "oracle.sh", entry["predict"], input_name, query_log, oracle_log)
    grammar = select_grammar(entry)
    cmd = [
        str(CDD_TOOL), "-i", str(work / input_name),
        "-o", str(outcome),
        "--test", str(wrapper),
        "--grammar", *[str(g) for g in grammar["files"]],
        "--start", grammar["start"],
        "--dd", conf,
        "--antlr", str(grammar["antlr"]),
        *( ["--parser", grammar["parser"]] if grammar.get("parser") else [] ),
        "--cache", "none",
        "--build-hidden-tokens",
        "--sys-recursion-limit", "10000000",
    ]
    proc = run_process(cmd, work, timeout, run_dir / "reducer.stdout", run_dir / "reducer.stderr")
    reduced = outcome / input_name
    return {
        "proc": proc,
        "reduced_src": reduced,
        "query_log": query_log,
        "tool_sha256": sha256_file(DATA / "zenodo" / "14425530" / "cdd-artifact.zip"),
        "artifact": "cdd",
        "grammar": [str(g) for g in grammar["files"]],
        "start": grammar["start"],
    }


def run_probbd_hdd(entry, conf, run_dir, timeout):
    work = run_dir / "stage1"
    work.mkdir(parents=True, exist_ok=True)
    outcome = run_dir / "output"
    outcome.mkdir(exist_ok=True)
    query_log = run_dir / "queries.log"
    oracle_log = run_dir / "oracle.log"
    input_name = entry["primary"].name
    shutil.copy2(entry["primary"], work / input_name)
    wrapper = make_oracle_wrapper(work / "oracle.sh", entry["predict"], input_name, query_log, oracle_log)
    grammar = select_grammar(entry)
    tool = PROBDD_TOOL if conf == "probbd" else PROBDD_DDMIN_TOOL
    # ProbDD picireny is Python2 + ANTLR4.9; pass its antlr explicitly.
    antlr = ANTLR49
    cmd = [
        str(tool), "-i", str(work / input_name),
        "-o", str(outcome),
        "--test", str(wrapper),
        "--grammar", *[str(g) for g in grammar["files"]],
        "--start", grammar["start"],
        "--antlr", str(grammar["antlr"]),
        *( ["--parser", grammar["parser"]] if grammar.get("parser") else [] ),
        "--cache", "none",
        "--build-hidden-tokens",
        "--sys-recursion-limit", "10000000",
    ]
    proc = run_process(cmd, work, timeout, run_dir / "reducer.stdout", run_dir / "reducer.stderr")
    reduced = outcome / input_name
    return {
        "proc": proc,
        "reduced_src": reduced,
        "query_log": query_log,
        "tool_sha256": sha256_file(tool),
        "artifact": "probbd",
        "grammar": [str(g) for g in grammar["files"]],
        "start": grammar["start"],
    }


def run_probbd_chisel(entry, conf, run_dir, timeout):
    if entry["language"] != "c":
        return {"status": "unsupported_language", "message": "Chisel-ProbDD adapter currently used on C inputs"}
    work = run_dir / "stage1"
    work.mkdir(parents=True, exist_ok=True)
    query_log = run_dir / "queries.log"
    oracle_log = run_dir / "oracle.log"
    input_name = "small.c"
    shutil.copy2(entry["primary"], work / input_name)
    wrapper = make_oracle_wrapper(work / "oracle.sh", entry["predict"], input_name, query_log, oracle_log)
    cmd = [
        str(CHISEL_TOOL),
        "--skip_local_dep", "--skip_global_dep", "--skip_dce",
        str(wrapper), input_name,
    ]
    proc = run_process(cmd, work, timeout, run_dir / "reducer.stdout", run_dir / "reducer.stderr")
    reduced = work / (input_name + ".chisel.c")
    return {
        "proc": proc,
        "reduced_src": reduced,
        "query_log": query_log,
        "tool_sha256": sha256_file(CHISEL_TOOL),
        "artifact": "probbd",
    }


def sfc_jars_for(entry, conf):
    # C++ Vulcan grammar variant: Perses/Vulcan cannot handle ANTLR element
    # labels in the stock C++ grammar (MinimalSparTreeGenerator TODO).  Only
    # the SFC C++ Vulcan path uses this label-free grammar variant; original
    # jars/grammar remain untouched for baselines and other languages.
    sfc_main, sfc_proteus = SFC_PERSES_JAR, SFC_PROTEUS_JAR
    if entry.get("language") == "c++" and conf in ("vulcan", "vulcan_proteus"):
        alt_main = SFC_PERSES_JAR.parent / "atn_perses_cpp_nolabel.jar"
        alt_proteus = SFC_PROTEUS_JAR.parent / "proteus_cpp_nolabel.jar"
        if alt_main.is_file() and alt_proteus.is_file():
            return alt_main, alt_proteus
    return sfc_main, sfc_proteus


def run_sfc(entry, conf, run_dir, timeout):
    query_log = run_dir / "queries.log"
    oracle_log = run_dir / "oracle.log"
    input_name = entry["primary"].name
    sfc_main, sfc_proteus = sfc_jars_for(entry, conf)
    base_extra = []
    if conf == "perses":
        jar, extra, stages = sfc_main, [], [("perses", sfc_main, [])]
    elif conf == "vulcan":
        jar, extra, stages = sfc_main, ["--enable-vulcan", "true"], [("vulcan", sfc_main, ["--enable-vulcan", "true"])]
    elif conf == "perses_proteus":
        jar, extra, stages = sfc_main, [], [
            ("perses", sfc_main, []),
            ("proteus", sfc_proteus, [
                "--query-caching", "true",
                "--subtree-size-limit", "40",
                "--on-demand-reducer-classes",
                "org.perses.reduction.reducer.IdentifierReducer,"
                "org.perses.reduction.reducer.vulcan.SubTreeReplacementReducer,"
                "org.perses.reduction.reducer.vulcan.SubTreeCanonicalizer,",
            ]),
        ]
    elif conf == "vulcan_proteus":
        jar, extra, stages = sfc_main, [], [
            ("vulcan", sfc_main, ["--enable-vulcan", "true"]),
            ("proteus", sfc_proteus, [
                "--query-caching", "true",
                "--subtree-size-limit", "40",
                "--on-demand-reducer-classes",
                "org.perses.reduction.reducer.IdentifierReducer,"
                "org.perses.reduction.reducer.vulcan.SubTreeReplacementReducer,"
                "org.perses.reduction.reducer.vulcan.SubTreeCanonicalizer,",
            ]),
        ]
    else:
        raise SystemExit(f"unknown sfc config: {conf}")

    stage_results = []
    current_input = entry["primary"]
    elapsed = 0.0
    rc_all = 0
    timed_out = False
    final_src = None
    remaining = None if timeout is None or timeout <= 0 else timeout
    for idx, (name, stage_jar, args) in enumerate(stages):
        stage_dir = run_dir / f"stage{idx+1}_{name}"
        work = stage_dir / "work"
        outcome = stage_dir / "output"
        work.mkdir(parents=True, exist_ok=True)
        outcome.mkdir(parents=True, exist_ok=True)
        dst_name = input_name
        shutil.copy2(current_input, work / dst_name)
        wrapper = make_oracle_wrapper(work / "oracle.sh", entry["predict"], dst_name, query_log, oracle_log)
        cmd = [
            "java", "-Xss10m", "-jar", str(stage_jar),
            "--test-script", str(wrapper),
            "--input-file", str(work / dst_name),
            "--output-dir", str(outcome),
            "--threads", "1",
            "--query-cache-type", "CONTENT_SHA512",
            "--code-format", "ORIG_FORMAT",
        ] + args
        if entry["language"] == "kotlin" and KOTLIN_EXT_JAR_WDD.is_file():
            cmd.extend(["--language-ext-jars", str(KOTLIN_EXT_JAR_WDD)])
        proc = run_process(cmd, work, remaining, stage_dir / "reducer.stdout", stage_dir / "reducer.stderr")
        elapsed += proc["seconds"]
        if remaining is not None:
            remaining = max(1, remaining - proc["seconds"])
        stage_results.append({"name": name, "proc": proc})
        if proc["timed_out"]:
            timed_out = True
            rc_all = proc["returncode"]
            break
        if proc["returncode"] != 0:
            rc_all = proc["returncode"]
            break
        reduced = outcome / dst_name
        if not reduced.is_file():
            cand = [p for p in outcome.iterdir() if p.is_file() and p.suffix in (".c", ".cpp", ".cc", ".cxx", ".h", ".java", ".rs", ".go", ".kt")]
            reduced = cand[0] if len(cand) == 1 else reduced
        if not reduced.is_file():
            rc_all = 1
            break
        current_input = reduced
        final_src = reduced

    return {
        "proc": {
            "cmd": [s["proc"]["cmd"] for s in stage_results],
            "returncode": rc_all,
            "timed_out": timed_out,
            "seconds": elapsed,
            "stage_results": stage_results,
        },
        "reduced_src": final_src if final_src else current_input,
        "query_log": query_log,
        "tool_sha256": sha256_file(jar),
        "artifact": "sfc",
        "stages": [s["name"] for s in stage_results],
    }


def overlay_rel(entry, target):
    """Path of a target file relative to the entry's input/ directory."""
    base = (entry["dir"] / "input").resolve()
    p = Path(target).resolve()
    try:
        return p.relative_to(base).as_posix()
    except ValueError:
        rel = p.relative_to(entry["dir"].resolve()).as_posix()
        return rel[len("input/"):] if rel.startswith("input/") else rel


def make_multifile_oracle_script(path, dataset_predict, overlay_dir, target_rel):
    """Oracle adapter for per-file reduction inside a multi-file project.

    The reducer invokes this script with a candidate file.  The script installs
    that candidate into the persistent overlay directory (which also contains
    the current versions of all other reduction_targets) and asks the dataset
    oracle to judge the whole directory project.
    """
    content = f"""#!/usr/bin/env bash
set -u
CAND="${{1:-}}"
if [ -z "$CAND" ] || [ ! -f "$CAND" ]; then
  echo "multi-file oracle: candidate missing: $CAND" >&2
  exit 125
fi
TARGET={json.dumps(str(overlay_dir / target_rel))}
mkdir -p "$(dirname "$TARGET")" || exit 125
cp -f "$CAND" "$TARGET" || exit 125
exec {json.dumps(str(dataset_predict))} {json.dumps(str(overlay_dir))}
"""
    path = Path(path)
    path.write_text(content)
    path.chmod(0o755)
    return path


def run_multifile_entry(entry, family, conf, run_dir, timeout,
                        original_tokens, original_primary_tokens):
    """File-level fixpoint reduction over every file in reduction_targets.

    Each pass reduces every target file in order while judging the whole
    project through the dataset oracle (directory overlay).  Passes repeat
    until a complete pass makes no token-reducing change to any target file.
    """
    targets = entry["reduction_targets"]
    rels = [overlay_rel(entry, t) for t in targets]
    overlay_dir = run_dir / "overlay"
    overlay_dir.mkdir(parents=True, exist_ok=True)
    for rel, target in zip(rels, targets):
        dst = overlay_dir / rel
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(target, dst)

    deadline = None if timeout is None or timeout <= 0 else time.monotonic() + timeout
    def remaining():
        if deadline is None:
            return None
        rem = deadline - time.monotonic()
        if rem <= 0:
            raise subprocess.TimeoutExpired("multi-file fixpoint", 0)
        return rem

    total_queries = 0
    total_seconds = 0.0
    any_timeout = False
    any_rc = 0
    passes = []
    changed_total = 0
    last_tool_sha = None
    last_artifact = family
    pass_idx = 0
    error_status = None
    error_message = None

    try:
        while True:
            pass_idx += 1
            pass_changes = []
            for idx, rel in enumerate(rels):
                current = overlay_dir / rel
                if not current.is_file():
                    continue
                before_bytes = current.read_bytes()
                before_tokens = cl100k_tokens_files([current])[0]
                sub_dir = run_dir / f"pass{pass_idx:02d}" / f"file{idx:03d}_{Path(rel).name}"
                sub_dir.mkdir(parents=True, exist_ok=True)
                oracle_script = make_multifile_oracle_script(
                    sub_dir / "oracle_project.sh", entry["predict"], overlay_dir, rel)
                sub_entry = dict(entry)
                sub_entry["primary"] = current
                sub_entry["predict"] = oracle_script
                t = remaining()
                if family == "cdd":
                    res = run_cdd_picireny(sub_entry, conf, sub_dir, t)
                elif family == "probbd_hdd":
                    res = run_probbd_hdd(sub_entry, conf, sub_dir, t)
                elif family == "probbd_chisel":
                    res = run_probbd_chisel(sub_entry, conf, sub_dir, t)
                elif family == "wdd":
                    res = run_wdd(sub_entry, conf, sub_dir, t)
                elif family == "perses_orig":
                    res = run_perses_orig(sub_entry, conf, sub_dir, t)
                elif family == "sfc":
                    res = run_sfc(sub_entry, conf, sub_dir, t)
                else:
                    raise SystemExit(f"unhandled family: {family}")
                if res.get("status") == "unsupported_language":
                    error_status = "unsupported_language"
                    error_message = res.get("message")
                    break
                proc = res.get("proc", {})
                total_queries += count_queries(res.get("query_log"))
                total_seconds += float(proc.get("seconds") or 0.0)
                if proc.get("timed_out"):
                    any_timeout = True
                if proc.get("returncode") not in (0, None):
                    any_rc = proc.get("returncode")
                if res.get("tool_sha256"):
                    last_tool_sha = res.get("tool_sha256")
                if res.get("artifact"):
                    last_artifact = res.get("artifact")
                # Restore the previously accepted file before deciding whether
                # to install the reducer's output (oracle wrapper leaves the
                # last tested candidate in the overlay).
                current.write_bytes(before_bytes)
                if proc.get("timed_out") or proc.get("returncode") not in (0, None):
                    error_status = "timeout" if proc.get("timed_out") else "reducer_error"
                    error_message = f"pass {pass_idx} file {rel} rc={proc.get('returncode')}"
                    break
                reduced = res.get("reduced_src")
                if not reduced or not Path(reduced).is_file():
                    continue
                after_tokens = cl100k_tokens_files([Path(reduced)])[0]
                if after_tokens < before_tokens:
                    shutil.copy2(reduced, current)
                    pass_changes.append({
                        "file": rel,
                        "before_tokens": before_tokens,
                        "after_tokens": after_tokens,
                        "subrun": str(sub_dir),
                    })
                else:
                    # keep the previously accepted file; restore already done
                    current.write_bytes(before_bytes)
                if deadline is not None and time.monotonic() >= deadline:
                    raise subprocess.TimeoutExpired("multi-file fixpoint", 0)
            passes.append({"pass": pass_idx, "changes": pass_changes})
            changed_total += len(pass_changes)
            if error_status is not None:
                break
            if not pass_changes:
                break
    except subprocess.TimeoutExpired:
        any_timeout = True
        error_status = "timeout"

    # Persist final reduced target files in run_dir/reduced/.
    reduced_dir = run_dir / "reduced"
    reduced_dir.mkdir(parents=True, exist_ok=True)
    reduced_paths = {}
    final_counts = []
    manifest_lines = []
    for rel in rels:
        src = overlay_dir / rel
        dst = reduced_dir / rel
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(src, dst)
        reduced_paths[rel] = str(dst)
        final_counts.append(cl100k_tokens_files([dst])[0])
        manifest_lines.append(f"{rel}:{sha256_file(dst)}")
    reduced_tokens = sum(final_counts) if len(final_counts) == len(rels) else None
    primary_rel = overlay_rel(entry, entry["primary"])
    primary_reduced = reduced_dir / primary_rel
    reduced_primary_tokens = cl100k_tokens_files([primary_reduced])[0] if primary_reduced.is_file() else None

    # Final oracle verification on the full reduced project overlay.
    verify_rc = None
    verify_seconds = None
    if error_status is None or error_status == "reducer_error":
        t0 = time.monotonic()
        try:
            vp = subprocess.run(
                [str(entry["predict"]), str(overlay_dir)],
                stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                text=True, errors="replace", timeout=remaining() if deadline else None,
            )
            verify_rc = vp.returncode
        except subprocess.TimeoutExpired:
            verify_rc = 124
        verify_seconds = time.monotonic() - t0

    if error_status is not None:
        status = error_status
    elif any_timeout:
        status = "timeout"
    elif any_rc != 0:
        status = "reducer_error"
    elif not primary_reduced.is_file():
        status = "no_reduced_file"
    else:
        status = "ok"

    manifest_sha = hashlib.sha256("\n".join(manifest_lines).encode()).hexdigest()
    result = {
        "entry": entry["entry_id"],
        "entry_dir": str(entry["dir"]),
        "reducer": "multi_file_fixpoint",
        "family": family,
        "config": conf,
        "language": entry["language"],
        "source_language": entry["source_language"],
        "defect_class": entry["defect_class"],
        "input_form": "original",
        "preprocess_cmd": None,
        "original_input_file": str(entry["primary"]),
        "original_input_sha256": sha256_file(entry["primary"]),
        "input_file": str(entry["primary"]),
        "input_sha256": sha256_file(entry["primary"]),
        "original_tokens": original_tokens,
        "reduced_tokens": reduced_tokens,
        "token_metric": "cl100k_base_sum_over_reduction_targets",
        "reduction_targets": entry["reduction_target_rels"],
        "token_file_count": len(targets),
        "original_tokens_primary": original_primary_tokens,
        "reduced_tokens_primary": reduced_primary_tokens,
        "status": status,
        "message": error_message,
        "returncode": any_rc if any_rc else 0,
        "timed_out": any_timeout,
        "wall_seconds": None,  # filled by caller
        "reducer_seconds": total_seconds,
        "queries": total_queries,
        "reduced_file": str(primary_reduced) if primary_reduced.is_file() else None,
        "reduced_sha256": sha256_file(primary_reduced) if primary_reduced.is_file() else None,
        "reduced_files_dir": str(reduced_dir),
        "reduced_files_manifest_sha256": manifest_sha,
        "verification_exit_code": verify_rc,
        "verification_seconds": verify_seconds,
        "artifact": last_artifact,
        "tool_sha256": last_tool_sha,
        "run_dir": str(run_dir),
        "multifile_fixpoint": {
            "passes": passes,
            "pass_count": len(passes),
            "changed_file_instances": changed_total,
            "converged": error_status is None and len(passes) > 0 and not passes[-1]["changes"],
        },
        "proc": {
            "returncode": any_rc if any_rc else 0,
            "timed_out": any_timeout,
            "seconds": total_seconds,
            "files_processed": len(targets),
        },
    }
    return result


def prepare_fresh_run_logs(run_dir):
    """Truncate append-only oracle logs when starting a fresh task attempt.

    If a task is resumed from an explicit checkpoint, preserve the logs so that
    accumulated query counts and wall time remain consistent.  Without a
    checkpoint (single-file runs, or a multi-file task restarted from scratch),
    old queries.log/oracle.log content must not leak into the new attempt.
    """
    run_dir = Path(run_dir)
    if (run_dir / "checkpoint.json").is_file():
        return False
    for name in ("queries.log", "oracle.log"):
        for p in run_dir.rglob(name):
            if p.is_file():
                p.write_text("")
    return True


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--entry", required=True, help="dataset entry directory")
    ap.add_argument("--reducer", required=True, choices=sorted(REDUCERS))
    ap.add_argument("--timeout", type=float, default=0.0, help="total wall-clock timeout in seconds; 0 disables timeout")
    ap.add_argument("--out", default=None, help="output run directory")
    ap.add_argument("--preprocess-c", action="store_true",
                    help="for C input containing preprocessor directives, run `gcc -E -P` and reduce that (required by artifact C grammars)")
    args = ap.parse_args()
    timeout = None if args.timeout is None or args.timeout <= 0 else args.timeout

    entry = read_entry(args.entry)
    if os.environ.get("CACHE_PREDICT"):
        os.environ["CACHE_REAL_PREDICT"] = str(entry["real_predict"])
        os.environ["CACHE_ENTRY"] = str(entry["dir"])
    family, conf = REDUCERS[args.reducer]
    stamp = time.strftime("%Y%m%d_%H%M%S")
    if args.out:
        run_dir = Path(args.out).resolve()
    else:
        run_dir = RUN_ROOT / f"{stamp}_{entry['entry_id']}_{args.reducer}"
    run_dir.mkdir(parents=True, exist_ok=True)
    prepare_fresh_run_logs(run_dir)
    pool_info = start_task_pool(entry, run_dir)

    original_input_file = entry["primary"]
    original_input_sha = sha256_file(original_input_file)
    input_form = "original"
    preprocess_cmd = None
    oracle_timeout = None if args.timeout <= 0 else max(60.0, min(args.timeout, 300.0))
    if args.preprocess_c and entry["language"] == "c":
        text = original_input_file.read_text(errors="ignore")
        if any(ln.lstrip().startswith("#") for ln in text.splitlines()):
            pp = run_dir / "input_preprocessed.c"
            pp_cmd = ["gcc", "-E", "-P", str(original_input_file), "-o", str(pp)]
            pproc = subprocess.run(pp_cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, errors="replace")
            if pproc.returncode != 0 or not pp.is_file() or pp.stat().st_size == 0:
                result = {"entry": entry["entry_id"], "reducer": args.reducer,
                          "status": "preprocess_error", "cmd": pp_cmd,
                          "output": pproc.stdout[-4000:]}
                (run_dir / "result.json").write_text(json.dumps(result, indent=2))
                print(json.dumps(result, indent=2))
                return 3
            # check that the dataset oracle accepts the preprocessed input
            chk = subprocess.run([str(entry["predict"]), str(pp)],
                                 stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                 text=True, errors="replace", timeout=(None if timeout is None else max(60.0, min(timeout, 300.0))))
            if chk.returncode != 0:
                result = {"entry": entry["entry_id"], "reducer": args.reducer,
                          "status": "oracle_rejects_preprocessed_input",
                          "preprocess_cmd": pp_cmd,
                          "oracle_exit_code": chk.returncode,
                          "oracle_output": chk.stdout[-4000:]}
                (run_dir / "result.json").write_text(json.dumps(result, indent=2))
                print(json.dumps(result, indent=2))
                return 4
            entry = dict(entry)
            entry["primary"] = pp
            entry["reduction_targets"] = [pp]
            entry["reduction_target_rels"] = [pp.name]
            input_form = "preprocessed-c"
            preprocess_cmd = pp_cmd
            print(f"[adapter] preprocessed C input accepted by oracle: {pp}", file=sys.stderr)
        else:
            print("[adapter] --preprocess-c set but input has no preprocessor directives; using original", file=sys.stderr)

    kotlin_extra = ["--language-ext-jars", str(KOTLIN_EXT_JAR_WDD)] if entry["language"] == "kotlin" and KOTLIN_EXT_JAR_WDD.is_file() else None
    scope_files = entry["reduction_targets"]
    scope_counts = cl100k_tokens_files(scope_files)
    original_tokens = sum(scope_counts)
    primary_index = scope_files.index(entry["primary"])
    original_primary_tokens = scope_counts[primary_index]
    input_sha = sha256_file(entry["primary"])

    start = time.monotonic()
    if len(entry["reduction_targets"]) > 1:
        result = run_multifile_entry(entry, family, conf, run_dir, timeout,
                                     original_tokens, original_primary_tokens)
        result["reducer"] = args.reducer
        result["wall_seconds"] = time.monotonic() - start
        result["pool"] = pool_info
        (run_dir / "result.json").write_text(json.dumps(result, indent=2))
        print(json.dumps(result, indent=2))
        return 0 if result.get("status") == "ok" else 1
    if family == "wdd":
        res = run_wdd(entry, conf, run_dir, timeout)
    elif family == "perses_orig":
        res = run_perses_orig(entry, conf, run_dir, timeout)
    elif family == "cdd":
        res = run_cdd_picireny(entry, conf, run_dir, timeout)
    elif family == "probbd_hdd":
        res = run_probbd_hdd(entry, conf, run_dir, timeout)
    elif family == "probbd_chisel":
        res = run_probbd_chisel(entry, conf, run_dir, timeout)
    elif family == "sfc":
        res = run_sfc(entry, conf, run_dir, timeout)
    else:
        raise SystemExit(f"unhandled family: {family}")
    elapsed_total = time.monotonic() - start

    if res.get("status") == "unsupported_language":
        result = {
            "entry": entry["entry_id"],
            "reducer": args.reducer,
            "entry_dir": str(entry["dir"]),
            "artifact": family,
            "status": "unsupported_language",
            "message": res.get("message"),
        }
        (run_dir / "result.json").write_text(json.dumps(result, indent=2))
        print(json.dumps(result, indent=2))
        return 2

    proc = res["proc"]
    query_log = res["query_log"]
    queries = count_queries(query_log)
    reduced_src = res.get("reduced_src")
    reduced_copy = None
    reduced_tokens = None
    reduced_primary_tokens = None
    reduced_sha = None
    verify_rc = None
    verify_seconds = None
    status = "ok"
    if proc.get("timed_out"):
        status = "timeout"
    elif proc.get("returncode") != 0:
        status = "reducer_error"
    elif not reduced_src or not Path(reduced_src).is_file():
        status = "no_reduced_file"
    else:
        reduced_copy = copy_reduced(reduced_src, run_dir / "reduced")
        reduced_primary_tokens = cl100k_tokens_files([reduced_copy])[0]
        reduced_tokens = original_tokens - original_primary_tokens + reduced_primary_tokens
        reduced_sha = sha256_file(reduced_copy)
        t0 = time.monotonic()
        vproc = subprocess.run(
            [str(entry["predict"]), str(reduced_copy)],
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, errors="replace",
            timeout=oracle_timeout,
        )
        verify_seconds = time.monotonic() - t0
        verify_rc = vproc.returncode

    result = {
        "entry": entry["entry_id"],
        "entry_dir": str(entry["dir"]),
        "reducer": args.reducer,
        "family": family,
        "config": conf,
        "language": entry["language"],
        "source_language": entry["source_language"],
        "defect_class": entry["defect_class"],
        "input_form": input_form,
        "preprocess_cmd": preprocess_cmd,
        "original_input_file": str(original_input_file),
        "original_input_sha256": original_input_sha,
        "input_file": str(entry["primary"]),
        "input_sha256": input_sha,
        "original_tokens": original_tokens,
        "reduced_tokens": reduced_tokens,
        "token_metric": "cl100k_base_sum_over_reduction_targets",
        "reduction_targets": entry["reduction_target_rels"],
        "token_file_count": len(entry["reduction_targets"]),
        "original_tokens_primary": original_primary_tokens,
        "reduced_tokens_primary": reduced_primary_tokens,
        "status": status,
        "returncode": proc.get("returncode"),
        "timed_out": proc.get("timed_out"),
        "wall_seconds": elapsed_total,
        "reducer_seconds": proc.get("seconds"),
        "queries": queries,
        "reduced_file": str(reduced_copy) if reduced_copy else None,
        "reduced_sha256": reduced_sha,
        "verification_exit_code": verify_rc,
        "verification_seconds": verify_seconds,
        "artifact": res.get("artifact"),
        "tool_sha256": res.get("tool_sha256"),
        "grammar": res.get("grammar"),
        "start": res.get("start"),
        "run_dir": str(run_dir),
        "pool": pool_info,
        "proc": proc,
    }
    if res.get("stages"):
        result["stages"] = res["stages"]
    if verify_rc not in (None, 0):
        result["verification_warning"] = "reduced candidate did not pass predict.sh"
    (run_dir / "result.json").write_text(json.dumps(result, indent=2))
    print(json.dumps(result, indent=2))
    return 0 if status == "ok" and verify_rc == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
