# Design notes

## Scheduler

The adaptive scheduler owns a fixed number of slots. Every slot maps an oracle
CPU and a reducer CPU belonging to the same physical core. A task runs in a
per-task cgroup under `$EXP_SLICE/tasks`; host memory is read from
`memory.peak`, and the oracle container's cgroup usage is added for Oracle
peak accounting. Admission is checked before launch:

- estimated peak = max(per-entry history, reducer-specific estimate) scaled by
  a safety factor, with priors for unseen entries and explicitly heavy entries;
- require predicted active peak + reserve + growth headroom <= available memory;
- respect the heavy-entry concurrency cap and per-entry probe cap;
- do not start a new task during the observation window after a ramp step.

Denied tasks stay queued. Running tasks are never frozen, because the
reducers and oracles use wall-clock timeouts and budget accounting.

`SERIALIZE_BY_ENTRY=1` makes the scheduler treat all reducers and baselines of
one bug entry as one group, so at most one task of that entry is active.

## Cache proxy

`server.py` is a local persistent lookup/store service. `client.sh` invokes the
entry's untouched `predict.sh` on a miss and records only the oracle side's
wall time. The cache key is content-addressed and includes the immutable image
id, so a changed oracle script or candidate cannot accidentally reuse a stale
verdict. `run_adapter_cached.py` starts and stops the server around an adapter
run and emits hit/miss events for timing reconstruction.

## Serialized oracle generation

Some oracle scripts sample JVM state with `jstack`. Under a single-CPU serial
oracle, the candidate JVM can exit while `jstack` is attaching; `jstack` may
then block until the JVM attach listener timeout (~10 s). The generated serial
oracle copies cap that attach wait at 2 seconds. This changes only the
temporary generated copy; dataset entries and their original scripts are not
modified. The seed verdicts and the slow-candidate behaviour are checked with
`validate_serial_oracles.py` and the cache-measured misses.

## Watchdog

The resident watchdog checks scheduler liveness, recent progress, result
ledgers, task cgroups and orphaned pool containers. It restarts only a clearly
dead scheduler within a small budget and cooldown. Ambiguous or systemic
failures produce an incident bundle and terminate for operator review rather
than looping restarts.
