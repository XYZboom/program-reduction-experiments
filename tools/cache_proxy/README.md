# External oracle cache proxy

Wrapper-side cache for dataset oracle calls.  Dataset entries, `predict.sh`,
oracles and reducers are never modified.

## Components

- `server.py`: persistent lookup/store service (one process per experiment)
- `client.sh`: per-call wrapper client; runs original `predict.sh` on miss
- `run_adapter_cached.py`: starts/stops the server around one adapter run

## Usage

```bash
python3 tools/cache_proxy/run_adapter_cached.py \
  --cache-db /path/to/cache.sqlite \
  --cache-mode cold \
  --cache-events /path/to/events.jsonl \
  --entry $DATASET_ROOT/datasets/gcc/gcc-111059 \
  --reducer cdd_hdd_cdd \
  --preprocess-c \
  --timeout 300 \
  --out /path/out
```

Modes: `cold` (lookup+store), `warm` (lookup+store; existing hits used),
`off` (run oracle without cache store).  `--cache-fail-policy closed` (default)
returns 125 if the cache server is unavailable; `oracle` falls back to the real
oracle and records the fallback in `CACHE_CLIENT_ERROR_LOG`.

## Cache key

`v2` key includes: entry_id, metadata canonical oracle hash, `predict.sh`
content hash, immutable `image_id` (`sha256:` required), sorted
`input.reduction_targets` hash, candidate content hash, candidate kind.

## Timing reconstruction

For a warm run:

```text
T_cold_est = T_warm - sum(full hit call walls) + sum(stored oracle miss walls)
```

`CACHE_CALL_LOG` records each wrapper call from start to exit.  The server's
stored miss wall is measured in `client.sh` around the original `predict.sh`
only, so it excludes cache lookup/store overhead.  Keep CDD reducer overhead in
`T_warm - sum(hit calls)`.

Do not use a cache-cold run wall as a pure-cold baseline: real reducers repeat
candidates, so cache-cold already contains hits.  Pure-cold baselines must run
with cache disabled (`mode=off` or no wrapper).
