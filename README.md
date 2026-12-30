# Program-Reduction Experiments

Experiment runner for cached program-reduction experiments across multiple
reducers and dataset entries.

The repository contains the orchestration code only. The dataset repository
and reducer toolchains/artifacts are separate inputs; dataset entries are never
modified by these tools.

## Components

| Path | Purpose |
|---|---|
| `replication_tasks/adaptive_core.py` | Memory prediction, admission policy, task/group models |
| `replication_tasks/run_adaptive_cached.py` | Adaptive memory-gated scheduler; launches cached adapter runs |
| `replication_tasks/task_cgroup_exec.py` | Root helper that moves a task into its cgroup before dropping privileges |
| `replication_tasks/watch_adaptive_experiments.py` | Resident watchdog for the scheduler and task cgroups |
| `replication_tasks/watch_cached_experiments.py` | Shared process/incident helpers |
| `replication_tasks/handoff_adaptive_scheduler.py` | One-shot policy switch while draining active tasks |
| `replication_tasks/start_adaptive_cached.sh` | Creates the isolated CPU cgroup and launches the scheduler inside it |
| `replication_tasks/run_adaptive_inside.sh` | Scheduler launcher with default experiment settings |
| `replication_tasks/run_cdd_probbd_full.py` | CDD + ProbDD task matrix |
| `replication_tasks/run_wdd_sfc_tasks.py` | WDD + SFC task matrix |
| `replication_tasks/offline_validate_adaptive.py` | Offline plan + scheduler/cgroup smoke validation |
| `replication_tasks/tests/test_adaptive_scheduler.py` | Unit tests for admission policy, memory predictor, task builder |
| `tools/cache_proxy/` | Verdict cache server/client, cached adapter wrapper, serialized-oracle generation |
| `tools/adapters/run_adapter.py` | CDD/ProbDD adapter entry point |
| `tools/adapters_wdd/run_adapter.py` | WDD/SFC adapter entry point |
| `grammars/` | C/C++ ANTLR grammars used by the reducers |

## Requirements

- Linux with cgroup v2 (`cpuset`, `memory`) and Docker.
- Passwordless `sudo` for the cgroup setup/helper commands, or run the setup
  commands yourself and run the scheduler as a user allowed to manage the slice.
- Python 3.10+; `tiktoken` for the `cl100k_base` token metric.
- The dataset repository checkout, with `datasets/<compiler>/<entry>/metadata.json`.
- Reducer toolchains and jars under `tools/` (or `$REDUCER_TOOLS_DIR`):

```text
tools/probbd/picireny
tools/probbd/picireny-ddmin
tools/probbd/chisel
tools/cdd/picireny
tools/wdd_patched/perses_deploy.jar
tools/wdd_patched/token_counter_deploy.jar
tools/wdd_patched/kotlin_language_oldapi.jar
tools/perses_orig/perses_deploy.jar
tools/perses_orig/token_counter_deploy.jar
tools/perses_orig/kotlin_language.jar
tools/sfc_patched_fixed/atn_perses_main_deploy.jar
tools/sfc_patched_fixed/proteus_main_deploy.jar
artifacts/sfc/binaries/token_counter_deploy.jar
```

ANTLR jars are expected at `~/.antlerinator/antlr-4.13.1-complete.jar` and
`~/.antlerinator/antlr-4.9-complete.jar` (matching the adapter defaults).
Dataset entry oracle pools use the images named in each entry's metadata; make
those images available to Docker locally.

## Environment

```bash
export EXPERIMENT_ROOT=/path/to/program-reduction-experiments
export DATASET_ROOT=/path/to/program-reduction-dataset   # contains datasets/
```

Useful overrides:

```bash
export CACHE_DB=$EXPERIMENT_ROOT/cache_pilot/oracle_cache_v2.sqlite
export CDD_RUN_ROOT=$EXPERIMENT_ROOT/replication_runs/cdd_probbd_cached
export WDD_RUN_ROOT=$EXPERIMENT_ROOT/replication_runs/wdd_sfc_cached
export EXP_SLICE=exp.slice
export EXP_CPUS=8-15,24-31          # isolated experiment CPU set
export ORACLE_CPU_BASE=8            # first oracle CPU in the isolated set
export REDUCER_CPU_BASE=24          # first reducer CPU (SMT sibling pairs)
export MAX_WORKERS=8
export INITIAL_WORKERS=4
export SERIALIZE_BY_ENTRY=1         # one task per bug entry at a time
```

The default CPU layout assumes an 8-slot experiment slice on a machine with
SMT pairs `8-15` and `24-31`. Adjust `EXP_CPUS`, `ORACLE_CPU_BASE`, and
`REDUCER_CPU_BASE` to the available hardware.

## Validation

Run the unit tests:

```bash
python3 -m unittest discover -s replication_tasks/tests -v
```

Run the offline plan and scheduler/cgroup smoke validation (needs the dataset
checkout and a few seconds of CPU):

```bash
DATASET_ROOT=$DATASET_ROOT python3 replication_tasks/offline_validate_adaptive.py
```

It writes `replication_tasks/adaptive_offline_validation.json`.

## Running the adaptive experiment

Create the isolated cgroup and start the scheduler:

```bash
EXP_SLICE=exp.slice EXP_CPUS=8-15,24-31 \
  bash replication_tasks/start_adaptive_cached.sh
```

Start the resident watchdog in a separate long-lived process:

```bash
python3 replication_tasks/watch_adaptive_experiments.py
```

The scheduler:

- starts at `INITIAL_WORKERS` and ramps toward `MAX_WORKERS` only after a
  memory observation window;
- predicts each task's peak memory from per-entry history and priors and admits
  tasks only when the predicted peak plus reserve fits in available memory;
- gives each slot one isolated oracle CPU and one reducer CPU, and records host
  memory peaks through per-task cgroups;
- runs repeats of one `(entry, reducer)` serially, and with
  `SERIALIZE_BY_ENTRY=1` runs any two tasks of the same entry serially;
- never freezes a running task, so wall-clock measurements stay valid.

The watchdog auto-restarts only a clearly dead scheduler and otherwise writes
an incident bundle and exits for operator review. It does not use cron.

## Cache proof and timing reconstruction

`tools/cache_proxy` wraps the dataset entry's own `predict.sh` and stores each
verdict by an immutable key (entry metadata, oracle script hash, image id,
reduction-target set hash, candidate hash, kind). A warm run reports both
actual wall time and cache hit stored oracle time. The estimated cold runtime
is:

```text
T_cold_est = T_warm - sum(full-hit call walls) + sum(stored oracle miss walls)
```

This is a reconstruction from cached measurements, not a claim about a
freshly timed cold run. Keep the raw per-run events and cache database when
reporting it.

## Serialized oracle copies

For oracle scripts that need to run with one CPU, `tools/cache_proxy/serial_predict.py`
generates a temporary single-CPU variant of the entry oracle and leaves the
dataset entry unchanged. It also caps `jstack` attach waits in those generated
copies to 2 seconds, avoiding a JVM attach race that can otherwise turn a
sub-second candidate rejection into a ~10 second wait. The original entries
remain untouched; `tools/cache_proxy/validate_serial_oracles.py` compares
original and serialized verdicts on seeds.

## License and data

No dataset contents or third-party reducer binaries are included here. Refer
to the dataset repository and the upstream reducer artifacts for their terms.
