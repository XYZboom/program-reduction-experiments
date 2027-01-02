#!/usr/bin/env python3
"""Unified adapters for running WDD / CDD / ProbDD / SFC reducers on dataset entries.

The dataset entry is never modified.  All files listed in
``input.reduction_targets`` are the reduction targets; there is no distinguished
input file.  The entry's own ``predict.sh`` is the oracle and handles all entry
files by overlaying the candidate onto the entry input tree.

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


def source_extensions(language):
    lang = (language or "").lower()
    if lang in ("c++", "cpp", "cxx"):
        return {".cpp", ".cc", ".cxx", ".c++", ".h", ".hpp", ".hh", ".hxx"}
    if lang == "c":
        return {".c", ".h"}
    if lang == "java":
        return {".java"}
    if lang == "rust":
        return {".rs"}
    if lang == "go":
        return {".go"}
    if lang == "kotlin":
        return {".kt"}
    return set()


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
    language = (meta.get("language") or "c").lower()
    declared_rel = inp.get("reduction_targets") or []
    if not declared_rel:
        files = inp.get("files") or []
        if len(files) == 1:
            declared_rel = files[:1]
        else:
            raise SystemExit(f"reduction_targets missing for multi-file entry {entry_dir}")
    # Every declared reduction target is reduced on equal footing.
    declared = []
    for rel in declared_rel:
        p = (entry_dir / rel).resolve()
        if p.is_file() and p not in declared:
            declared.append(p)
    if not declared:
        raise SystemExit(f"no valid reduction targets for {entry_dir}")
    targets = declared
    target_rels = list(declared_rel)
    all_files = []
    for rel in inp.get("files") or []:
        p = (entry_dir / rel).resolve()
        if p.is_file() and p not in all_files:
            all_files.append(p)
    dep_files = [p for p in all_files if p not in set(targets)]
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
        "language": language,
        "source_language": (meta.get("source_language") or "").lower(),
        "defect_class": meta.get("defect_class") or meta.get("category") or "",
        "reduction_targets": targets,
        "reduction_target_rels": target_rels,
        "declared_reduction_targets": declared,
        "source_dependency_files": dep_files,
        "predict": predict,
        "real_predict": real_predict,
    }


def start_task_pool(entry, run_dir):
    """Start one persistent --init container for this task and point predict.sh's
    built-in pool mode (PREDICT_POOL_STATE / PREDICT_POOL_DIR) at it.

    The dataset's predict.sh already implements pool mode via `docker exec`;
    a per-task container avoids the known fixed-container-0 contention and
    the sleep-PID1 zombie issue of docker/pool.sh during long reductions.
    """
    meta = entry.get("meta") or {}
    image = meta.get("image")
    if not image:
        return None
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
    name = f"wdd-pool-{entry['entry_id']}-{key}"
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
        print(f"[pool] failed to start pool container for {entry['entry_id']}: "
              f"{p.stderr.strip()[-400:]}", file=sys.stderr, flush=True)
        return None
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
    cache_dir = TOOLS / "adapters_wdd" / ".cl100k_cache"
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
            tmp = cpath.with_suffix(f".tmp.{os.getpid()}.{time.time_ns()}")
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


def make_project_oracle_wrapper(path, entry, project_dir, target_rel, input_name, query_log, oracle_log):
    """Oracle wrapper for joint multi-file reduction.

    Every oracle call materialises a complete entry view from the current
    project tree, replaces exactly one target source file with the candidate,
    and runs the dataset predict.sh without arguments (so predict.sh judges its
    own input tree).  Other target files remain at their current reduced state.
    Instead of copying the whole project tree for every query, keep a small
    target-file overlay (created once per work directory) and let predict.sh
    overlay it on the dataset input.  This removes the duplicate full-tree
    copies that used to happen inside the wrapper and inside predict.sh.
    """
    target_rels = list(entry.get("reduction_target_rels") or [target_rel])
    targets_bash = " ".join(json.dumps(x) for x in target_rels)
    content = f"""#!/usr/bin/env bash
set -u
PREDICT={json.dumps(str(entry["predict"]))}
PROJECT={json.dumps(str(project_dir))}
TARGET_REL={json.dumps(target_rel)}
INPUT_NAME={json.dumps(input_name)}
TARGET_RELS=({targets_bash})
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
OVERLAY="$(cd "$(dirname "$0")" && pwd)/.oracle_overlay"
if [ ! -f "$OVERLAY/.ready" ]; then
  rm -rf "$OVERLAY"
  mkdir -p "$OVERLAY" || exit 125
  for rel in "${{TARGET_RELS[@]}}"; do
    if [ -f "$PROJECT/$rel" ]; then
      case "$rel" in input/*) rel_input="${{rel#input/}}" ;; *) rel_input="$rel" ;; esac
      mkdir -p "$OVERLAY/$(dirname "$rel_input")" || exit 125
      cp -a "$PROJECT/$rel" "$OVERLAY/$rel_input" || exit 125
    fi
  done
  : > "$OVERLAY/.ready"
fi
case "$TARGET_REL" in input/*) target_input="${{TARGET_REL#input/}}" ;; *) target_input="$TARGET_REL" ;; esac
DST="$OVERLAY/$target_input"
mkdir -p "$(dirname "$DST")"
rm -f "$DST"
cp -f "$CAND" "$DST" || exit 125
chmod u+w "$DST"
printf '%s\\n' "$(date +%s%N)" >> "$QUERY_LOG"
"$PREDICT" "$OVERLAY" >> "$ORACLE_LOG" 2>&1
exit $?
"""
    path = Path(path)
    path.write_text(content)
    path.chmod(0o755)
    return path


def init_joint_project(entry, project_dir):
    if project_dir.exists():
        shutil.rmtree(project_dir)
    project_dir.mkdir(parents=True)
    shutil.copytree(entry["dir"] / "input", project_dir / "input", symlinks=True)
    for p in (project_dir / "input").rglob("*"):
        if p.is_file() and not p.is_symlink():
            try:
                os.chmod(p, p.stat().st_mode | 0o200)
            except OSError:
                pass


def sfc_stage_spec(conf):
    if conf == "perses":
        return [("perses", SFC_PERSES_JAR, [])]
    if conf == "vulcan":
        return [("vulcan", SFC_PERSES_JAR, ["--enable-vulcan", "true"])]
    if conf == "perses_proteus":
        return [
            ("perses", SFC_PERSES_JAR, []),
            ("proteus", SFC_PROTEUS_JAR, [
                "--query-caching", "true",
                "--subtree-size-limit", "40",
                "--on-demand-reducer-classes",
                "org.perses.reduction.reducer.IdentifierReducer,"
                "org.perses.reduction.reducer.vulcan.SubTreeReplacementReducer,"
                "org.perses.reduction.reducer.vulcan.SubTreeCanonicalizer,",
            ]),
        ]
    if conf == "vulcan_proteus":
        return [
            ("vulcan", SFC_PERSES_JAR, ["--enable-vulcan", "true"]),
            ("proteus", SFC_PROTEUS_JAR, [
                "--query-caching", "true",
                "--subtree-size-limit", "40",
                "--on-demand-reducer-classes",
                "org.perses.reduction.reducer.IdentifierReducer,"
                "org.perses.reduction.reducer.vulcan.SubTreeReplacementReducer,"
                "org.perses.reduction.reducer.vulcan.SubTreeCanonicalizer,",
            ]),
        ]
    raise SystemExit(f"unknown sfc config: {conf}")


def run_one_target(entry, family, conf, project_dir, target_rel, stage_dir, query_log, oracle_log, timeout, kotlin_extra):
    current = project_dir / target_rel
    if not current.is_file():
        return {"proc": {"cmd": [], "returncode": 1, "timed_out": False, "seconds": 0.0},
                "reduced_src": None, "artifact": family, "status": "missing_target"}
    if current.stat().st_size == 0:
        return {"proc": {"cmd": [], "returncode": 0, "timed_out": False, "seconds": 0.0},
                "reduced_src": current, "artifact": family, "status": "skipped_empty"}
    target_name = current.name
    if family in ("wdd", "perses_orig"):
        work = stage_dir / "work"
        outcome = stage_dir / "output"
        work.mkdir(parents=True, exist_ok=True)
        outcome.mkdir(parents=True, exist_ok=True)
        shutil.copy2(current, work / target_name)
        wrapper = make_project_oracle_wrapper(work / "oracle.sh", entry, project_dir, target_rel,
                                              target_name, query_log, oracle_log)
        if family == "wdd":
            jar = WDD_JAR
            cmd = ["java", "-jar", str(jar), "--alg", conf,
                   "--query-caching", "FALSE", "--code-format", "ORIG_FORMAT",
                   "--test-script", str(wrapper), "--input-file", str(work / target_name),
                   "--output-dir", str(outcome), "--threads", "1"]
            extra_jar = KOTLIN_EXT_JAR_WDD
        else:
            jar = PERSES_ORIG_JAR
            cmd = ["java", "-jar", str(jar), "--query-caching", "FALSE",
                   "--code-format", "ORIG_FORMAT", "--test-script", str(wrapper),
                   "--input-file", str(work / target_name), "--output-dir", str(outcome),
                   "--threads", "1"]
            if conf == "pristine_hdd":
                cmd.extend(["--alg", "pristine_hdd"])
            elif conf == "vulcan":
                cmd.extend(["--enable-vulcan", "true"])
            elif conf != "perses":
                raise SystemExit(f"unknown perses_orig config: {conf}")
            extra_jar = KOTLIN_EXT_JAR
        if entry["language"] == "kotlin" and extra_jar.is_file():
            cmd.extend(["--language-ext-jars", str(extra_jar)])
        proc = run_process(cmd, work, timeout, stage_dir / "reducer.stdout", stage_dir / "reducer.stderr")
        reduced = outcome / target_name
        if not reduced.is_file():
            cand = [p for p in outcome.iterdir() if p.is_file() and p.name != target_name]
            if len(cand) == 1:
                reduced = cand[0]
        return {"proc": proc, "reduced_src": reduced if reduced.is_file() else None,
                "tool_sha256": sha256_file(jar), "artifact": family, "status": "ok"}

    if family == "sfc":
        stages = sfc_stage_spec(conf)
        current_input = current
        stage_results = []
        timed_out = False
        rc_all = 0
        elapsed = 0.0
        final_src = None
        remaining = None if timeout is None or timeout <= 0 else timeout
        for idx, (name, stage_jar, args) in enumerate(stages):
            if current_input.stat().st_size == 0:
                break
            sd = stage_dir / f"stage{idx+1}_{name}"
            work = sd / "work"
            outcome = sd / "output"
            work.mkdir(parents=True, exist_ok=True)
            outcome.mkdir(parents=True, exist_ok=True)
            shutil.copy2(current_input, work / target_name)
            wrapper = make_project_oracle_wrapper(work / "oracle.sh", entry, project_dir,
                                                  target_rel, target_name, query_log, oracle_log)
            cmd = ["java", "-Xss10m", "-jar", str(stage_jar),
                   "--test-script", str(wrapper), "--input-file", str(work / target_name),
                   "--output-dir", str(outcome), "--threads", "1",
                   "--query-cache-type", "CONTENT_SHA512", "--code-format", "ORIG_FORMAT"] + args
            if entry["language"] == "kotlin" and KOTLIN_EXT_JAR_WDD.is_file():
                cmd.extend(["--language-ext-jars", str(KOTLIN_EXT_JAR_WDD)])
            proc = run_process(cmd, work, remaining, sd / "reducer.stdout", sd / "reducer.stderr")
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
            reduced = outcome / target_name
            if not reduced.is_file():
                cand = [p for p in outcome.iterdir() if p.is_file() and p.name != target_name]
                if len(cand) == 1:
                    reduced = cand[0]
            if not reduced.is_file():
                rc_all = 1
                break
            cur_n = cl100k_tokens_files([current_input])[0]
            new_n = cl100k_tokens_files([reduced])[0]
            if new_n is not None and cur_n is not None and new_n < cur_n:
                tmp = current.with_name(current.name + ".new")
                shutil.copyfile(reduced, tmp)
                os.chmod(tmp, tmp.stat().st_mode | 0o200)
                os.replace(tmp, current)
                current_input = current
                final_src = reduced
            else:
                final_src = current_input
                break
        proc = {"cmd": [s["proc"]["cmd"] for s in stage_results], "returncode": rc_all,
                "timed_out": timed_out, "seconds": elapsed, "stage_results": stage_results}
        return {"proc": proc, "reduced_src": final_src, "tool_sha256": sha256_file(SFC_PERSES_JAR),
                "artifact": "sfc", "status": "ok", "stages": [s["name"] for s in stage_results]}

    raise SystemExit(f"joint reduction unsupported family: {family}")


def run_joint_multi(entry, family, conf, run_dir, timeout, kotlin_extra, oracle_timeout):
    joint_root = run_dir / "joint"
    project = joint_root / "project"
    query_log = run_dir / "queries.log"
    oracle_log = run_dir / "oracle.log"
    targets = list(entry["reduction_target_rels"])
    mp = os.environ.get("JOINT_MAX_PASSES", "")
    max_passes = int(mp) if mp else 0
    ckpt_path = joint_root / "checkpoint.json"
    state = None
    if ckpt_path.is_file() and project.is_dir():
        try:
            old = json.loads(ckpt_path.read_text())
            if old.get("entry") == entry["entry_id"] and old.get("targets") == targets:
                state = old
        except Exception:
            state = None
    if state is None:
        init_joint_project(entry, project)
        # Fresh start after an abandoned, non-checkpointed attempt: discard its
        # append-only oracle logs so queries matches this attempt's wall time.
        query_log.write_text("")
        oracle_log.write_text("")
        state = {
            "version": 1,
            "entry": entry["entry_id"],
            "targets": targets,
            "pass_no": 1,
            "next_index": 0,
            "changed_in_pass": False,
            "pass_results": [],
            "all_target_results": [],
            "passes_done": 0,
            "overall_rc": 0,
            "any_timeout": False,
            "total_seconds": 0.0,
            "tool_sha": None,
            "completed": False,
        }
        print(f"[joint] {entry['entry_id']} fresh project targets={len(targets)}", flush=True)
    else:
        print(f"[joint] {entry['entry_id']} RESUMING pass={state.get('pass_no')} "
              f"next_index={state.get('next_index')} completed={state.get('completed')}", flush=True)

    def save_state():
        joint_root.mkdir(parents=True, exist_ok=True)
        tmp = ckpt_path.with_suffix(".tmp")
        tmp.write_text(json.dumps(state, indent=2))
        os.replace(tmp, ckpt_path)

    while not state.get("completed"):
        pass_no = state["pass_no"]
        idx = state["next_index"]
        if idx >= len(targets):
            pass_results = state["pass_results"]
            (joint_root / f"round_{pass_no}.json").write_text(json.dumps(pass_results, indent=2))
            changed = bool(state["changed_in_pass"])
            print(f"[joint] {entry['entry_id']} pass {pass_no} changed={changed}", flush=True)
            state["passes_done"] = pass_no
            if not changed or (max_passes and pass_no >= max_passes):
                state["completed"] = True
                save_state()
                break
            state["pass_no"] = pass_no + 1
            state["next_index"] = 0
            state["changed_in_pass"] = False
            state["pass_results"] = []
            save_state()
            continue

        rel = targets[idx]
        tpath = project / rel
        if not tpath.is_file():
            tr = {"pass": pass_no, "target": rel, "status": "missing_target",
                  "before_tokens": None, "after_tokens": None, "queries": 0, "seconds": 0.0}
            state["pass_results"].append(tr)
            state["all_target_results"].append(tr)
            state["next_index"] = idx + 1
            save_state()
            continue
        before_tokens = cl100k_tokens_files([tpath])[0]
        if not before_tokens:
            tr = {"pass": pass_no, "target": rel, "status": "skipped_empty",
                  "before_tokens": 0, "after_tokens": 0, "queries": 0, "seconds": 0.0}
            state["pass_results"].append(tr)
            state["all_target_results"].append(tr)
            state["next_index"] = idx + 1
            save_state()
            continue

        tag = f"{idx:03d}_{hashlib.sha256(rel.encode()).hexdigest()[:8]}_{tpath.name}"
        stage_dir = joint_root / f"p{pass_no}" / tag
        if stage_dir.exists():
            shutil.rmtree(stage_dir)
        stage_dir.mkdir(parents=True, exist_ok=True)
        q_before = count_queries(query_log)
        r = run_one_target(entry, family, conf, project, rel, stage_dir,
                           query_log, oracle_log, timeout, kotlin_extra)
        proc = r["proc"]
        state["total_seconds"] = (state.get("total_seconds") or 0.0) + (proc.get("seconds") or 0.0)
        if proc.get("timed_out"):
            state["any_timeout"] = True
        if proc.get("returncode") != 0:
            state["overall_rc"] = 1
        if r.get("tool_sha256"):
            state["tool_sha"] = r["tool_sha256"]
        status = "ok"
        reduced_target = False
        if proc.get("timed_out"):
            status = "timeout"
        elif proc.get("returncode") != 0:
            status = "reducer_error"
        elif family == "sfc":
            after = cl100k_tokens_files([tpath])[0]
            if after is not None and after < before_tokens:
                reduced_target = True
                status = "reduced"
            else:
                status = "no_reduction"
        else:
            reduced = r.get("reduced_src")
            if reduced and Path(reduced).is_file():
                new_tokens = cl100k_tokens_files([reduced])[0]
                if new_tokens is not None and new_tokens < before_tokens:
                    tmp = tpath.with_name(tpath.name + ".new")
                    shutil.copyfile(reduced, tmp)
                    os.chmod(tmp, tmp.stat().st_mode | 0o200)
                    os.replace(tmp, tpath)
                    reduced_target = True
                    status = "reduced"
                else:
                    status = "no_reduction"
            else:
                status = "no_reduced_file"
        if reduced_target:
            state["changed_in_pass"] = True
        after_tokens = cl100k_tokens_files([tpath])[0] if tpath.is_file() else None
        q_after = count_queries(query_log)
        tr = {"pass": pass_no, "target": rel, "status": status,
              "before_tokens": before_tokens, "after_tokens": after_tokens,
              "queries": q_after - q_before, "seconds": round(proc.get("seconds") or 0.0, 3)}
        state["pass_results"].append(tr)
        state["all_target_results"].append(tr)
        (stage_dir / "result.json").write_text(json.dumps(tr, indent=2))
        state["next_index"] = idx + 1
        save_state()
        print(f"[joint p{pass_no} {idx+1}/{len(targets)}] {entry['entry_id']} {rel} "
              f"status={status} tokens={before_tokens}->{after_tokens}", flush=True)

    reduced_dir = run_dir / "reduced"
    reduced_files = {}
    for rel in targets:
        src = project / rel
        if src.is_file():
            dst = reduced_dir / rel
            dst.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(src, dst)
            reduced_files[rel] = str(dst)
    reduced_counts = [cl100k_tokens_files([project / rel])[0] for rel in targets]
    reduced_tokens = sum(x for x in reduced_counts if x is not None)

    verify_dir = run_dir / "verify_project"
    if verify_dir.exists():
        shutil.rmtree(verify_dir)
    verify_dir.mkdir(parents=True)
    shutil.copy2(entry["dir"] / "metadata.json", verify_dir / "metadata.json")
    shutil.copy2(entry["predict"], verify_dir / "predict.sh")
    os.chmod(verify_dir / "predict.sh", 0o755)
    shutil.copytree(project / "input", verify_dir / "input", symlinks=True)
    t0 = time.monotonic()
    vproc = subprocess.run(
        ["bash", str(verify_dir / "predict.sh")],
        cwd=str(verify_dir), stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
        text=True, errors="replace", timeout=oracle_timeout,
    )
    verify_seconds = time.monotonic() - t0
    proc = {"cmd": [f"joint:{family}:{conf}:passes={state.get('passes_done')}"],
            "returncode": state.get("overall_rc", 0),
            "timed_out": bool(state.get("any_timeout")),
            "seconds": state.get("total_seconds", 0.0),
            "target_results": state.get("all_target_results", [])}
    return {
        "proc": proc,
        "reduced_tokens": reduced_tokens,
        "reduced_files": reduced_files,
        "joint_passes": state.get("passes_done"),
        "joint_target_results": state.get("all_target_results", []),
        "verification_exit_code": vproc.returncode,
        "verification_seconds": verify_seconds,
        "query_log": query_log,
        "tool_sha256": state.get("tool_sha"),
        "artifact": family,
    }


def sole_target(entry):
    targets = entry["reduction_targets"]
    if len(targets) != 1:
        raise SystemExit(f"non-joint reducer requires a single reduction target for {entry['entry_id']}")
    return targets[0]


def run_wdd(entry, conf, run_dir, timeout):
    work = run_dir / "stage1"
    work.mkdir(parents=True, exist_ok=True)
    inp_dir = work / "input"
    inp_dir.mkdir(exist_ok=True)
    outcome = run_dir / "output"
    outcome.mkdir(exist_ok=True)
    query_log = run_dir / "queries.log"
    oracle_log = run_dir / "oracle.log"
    input_path = sole_target(entry)
    input_name = input_path.name
    shutil.copy2(input_path, inp_dir / input_name)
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
    input_path = sole_target(entry)
    input_name = input_path.name
    shutil.copy2(input_path, inp_dir / input_name)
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
    input_path = sole_target(entry)
    input_name = input_path.name
    shutil.copy2(input_path, work / input_name)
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
    input_path = sole_target(entry)
    input_name = input_path.name
    shutil.copy2(input_path, work / input_name)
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
    shutil.copy2(sole_target(entry), work / input_name)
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
    input_path = sole_target(entry)
    input_name = input_path.name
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
    current_input = input_path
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
    pool_info = start_task_pool(entry, run_dir)

    target_files = entry["reduction_targets"]
    original_input_file = target_files[0] if len(target_files) == 1 else None
    original_input_sha = sha256_file(original_input_file) if original_input_file else None
    input_form = "original"
    preprocess_cmd = None
    oracle_timeout = None if args.timeout <= 0 else max(60.0, min(args.timeout, 300.0))
    if args.preprocess_c and len(target_files) != 1:
        raise SystemExit("--preprocess-c requires a single reduction target")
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

    start = time.monotonic()
    joint_mode = len(entry["reduction_targets"]) > 1 and family in ("wdd", "perses_orig", "sfc")
    if not joint_mode:
        # Single-file runs have no mid-task checkpoint; a retry starts from the
        # original input, so old append-only logs must not leak into queries.
        (run_dir / "queries.log").write_text("")
        (run_dir / "oracle.log").write_text("")
    if joint_mode:
        res = run_joint_multi(entry, family, conf, run_dir, timeout, kotlin_extra, oracle_timeout)
    elif family == "wdd":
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
    reduced_sha = None
    verify_rc = None
    verify_seconds = None
    status = "ok"
    if joint_mode:
        if proc.get("timed_out"):
            status = "timeout"
        elif proc.get("returncode") != 0:
            status = "reducer_error"
        elif not res.get("reduced_files"):
            status = "no_reduced_file"
        else:
            reduced_tokens = res.get("reduced_tokens")
            verify_rc = res.get("verification_exit_code")
            verify_seconds = res.get("verification_seconds")
    elif proc.get("timed_out"):
        status = "timeout"
    elif proc.get("returncode") != 0:
        status = "reducer_error"
    elif not reduced_src or not Path(reduced_src).is_file():
        status = "no_reduced_file"
    else:
        reduced_copy = copy_reduced(reduced_src, run_dir / "reduced")
        reduced_tokens = cl100k_tokens_files([reduced_copy])[0]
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
        "original_input_files": [str(p) for p in entry["reduction_targets"]],
        "original_tokens": original_tokens,
        "reduced_tokens": reduced_tokens,
        "token_metric": "cl100k_base_sum_over_reduction_targets",
        "reduction_targets": entry["reduction_target_rels"],
        "token_file_count": len(entry["reduction_targets"]),
        "declared_reduction_target_count": len(entry["declared_reduction_targets"]),
        "source_dependency_file_count": len(entry["source_dependency_files"]),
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
        "proc": proc,
    }
    if res.get("stages"):
        result["stages"] = res["stages"]
    result["reduction_mode"] = "joint_multi_file" if joint_mode else "single_source_file"
    if joint_mode:
        result["reduced_files"] = res.get("reduced_files")
        result["joint_passes"] = res.get("joint_passes")
        result["joint_target_results"] = res.get("joint_target_results")
    if verify_rc not in (None, 0):
        result["verification_warning"] = "reduced candidate did not pass predict.sh"
    (run_dir / "result.json").write_text(json.dumps(result, indent=2))
    print(json.dumps(result, indent=2))
    return 0 if status == "ok" and verify_rc == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
