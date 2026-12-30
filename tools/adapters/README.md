# Reducer adapters (WDD / CDD / ProbDD / SFC)

`run_adapter.py` wraps the original artifact implementations and the dataset
`predict.sh` oracle.  It never modifies dataset entries.

## Usage

```bash
python3 run_adapter.py \
  --entry $DATASET_ROOT/datasets/gcc/gcc-111059 \
  --reducer wdd_perses_wdd \
  --preprocess-c \
  --timeout 600
```

`--out` selects a run directory (default: `$EXPERIMENT_ROOT/adapter_runs/<timestamp>_<entry>_<reducer>`).
Result JSON is written to `<run>/result.json`.

## Reducer names

- WDD artifact: `wdd_perses_ddmin`, `wdd_perses_wdd`, `wdd_perses_probdd`, `wdd_perses_wprobdd`, `wdd_hdd_ddmin`, `wdd_hdd_wdd`, `wdd_hdd_probdd`, `wdd_hdd_wprobdd`
- CDD artifact: `cdd_hdd_ddmin`, `cdd_hdd_cdd`; ProbDD baseline for CDD uses ProbDD original artifact: `cdd_hdd_probbd`
- ProbDD artifact: `probbd_hdd_ddmin`, `probbd_hdd_probbd`, `probbd_chisel_probbd`
- SFC artifact: `sfc_perses`, `sfc_vulcan`, `sfc_perses_proteus` (two-stage), `sfc_vulcan_proteus` (two-stage)

## Input forms and compatibility

- The primary file named by `metadata.json` (`input.primary`) is reduced; support files stay in the dataset entry and are supplied to `predict.sh` by the oracle wrapper. Multi-file entries are therefore supported through the dataset oracle's overlay/materialisation logic.
- **Multi-file reduction fixpoint**: when `input.reduction_targets` has more than one file, the adapter runs a file-level fixpoint over every target file:
  - each target is reduced with the artifact reducer while the oracle judges the whole project through a directory overlay (`predict.sh <overlay_dir>`);
  - a pass visits all target files in order, installing a reduced file only when its `cl100k_base` token count strictly decreases;
  - passes repeat until a complete pass produces no change on any target file (`multifile_fixpoint.converged` in result JSON);
  - final reduced files are stored under `<run>/reduced/<input-relative path>`, and result records `monitor`-style `multifile_fixpoint.passes`, `pass_count`, `changed_file_instances`, `converged`, plus `reduced_files_manifest_sha256`.
- **Token metric scope (multi-file)**: for every entry, the statistical scope is all files in `input.reduction_targets` if present (otherwise `input.primary` alone). `original_tokens` and `reduced_tokens` are `cl100k_base` token sums over **all** files in that scope, not just the primary:
  - `original_tokens = sum(cl100k(f) for f in reduction_targets)`
  - `reduced_tokens = sum(cl100k(final f) for f in reduction_targets)` (single-target entries keep `original - primary + reduced_primary`)
  - Result records `token_metric`, `reduction_targets`, `token_file_count`, plus `original_tokens_primary` / `reduced_tokens_primary`.
  - Support files not in `reduction_targets` are never counted.
  - `cl100k_base` is used because multi-file scopes include config/data files (e.g. `Cargo.toml`, `go.mod`, testdata) that the language-specific Perses `token_counter` cannot parse; token counts are cached by file-content SHA-256 under `tools/adapters/.cl100k_cache`.
- For ANTLR-based C reducers (WDD/SFC Java Perses, CDD, ProbDD HDD), the artifact C grammar (`C.g4`) does not parse preprocessor directives. Use `--preprocess-c` when the C primary contains `#...` lines: the adapter runs `gcc -E -P`, verifies that `predict.sh` accepts the preprocessed input, then reduces that file. The result records `input_form=preprocessed-c` and `preprocess_cmd`.
- C++ entries use `CPP14Lexer.g4`/`CPP14Parser.g4` (+ `CPP14ParserBase.py`) for `translationUnit`, or `CPP20Lexer.g4`/`CPP20Parser.g4` for `start_`.
- Java Perses-based adapters (WDD/SFC) only accept C inputs.
- Chisel-ProbDD is Clang-based and handles raw C directly.

## Query accounting and metrics

The generated oracle wrapper appends one line per invocation to `queries.log`
before calling `predict.sh`; `queries` in the result is that count.  `wall_seconds`
is adapter wall-clock time.  `original_tokens`/`reduced_tokens` are `cl100k_base`
token sums over all files in `input.reduction_targets` (or `input.primary` if no
such list); see the metric-scope rule above.  The reduced file is re-checked once
with `predict.sh` (`verification_exit_code`); that check is not counted in `queries`.

**Docker pool mode**: every adapter task starts one persistent `cdd-pool-<entry>-<hash>`
container (`--init`, 2 CPU / 2GB, same image) and sets `PREDICT_POOL_STATE` /
`PREDICT_POOL_DIR` so `predict.sh` uses its built-in `docker exec` pool mode.
The container is removed when the adapter exits; pool start failure is fatal.

**Fresh retry log hygiene**: `queries.log` / `oracle.log` are append-only.  When
starting a fresh attempt (no `checkpoint.json` in the run dir, including every
single-file retry), the adapter truncates stale query/oracle logs under the run
dir; the runner also archives any abandoned non-ok/incomplete output directory
by renaming it to `*.abandoned_<timestamp>` before starting a clean out dir.
Checkpoint resumes may preserve logs only when cumulative query count and wall
time are both stored in the checkpoint.

## Notes on artifacts

- CDD venv (`~/.local/venvs/cdd-py312`) had to be made compatible with the
  artifact's `picire-21.8` API (installed `picireny` call signatures and bundled
  ANTLRv4 parser generation are shimmed; algorithm code in `picire` is unchanged).
- C++ grammars and the `CPP14ParserBase.py` helper are in
  `$EXPERIMENT_ROOT/grammars/`.
