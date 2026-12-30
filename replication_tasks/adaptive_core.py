#!/usr/bin/env python3
"""Core data structures, memory prediction and admission policy for the
adaptive cached replication scheduler.

The module is intentionally side-effect free so it can be unit-tested and used
in ``--plan-only`` / offline validation without touching the running experiment.
"""
from __future__ import annotations

import json
import math
import os
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, Iterable, List, Optional, Tuple

GIB = 1 << 30


@dataclass
class AdaptiveConfig:
    max_workers: int = 8
    initial_workers: int = 4
    oracle_cpu_base: int = 8
    reducer_cpu_base: int = 24
    reserve_bytes: int = 8 * GIB
    safety_factor: float = 1.25
    unseen_reducer_factor: float = 1.10
    unknown_prior_bytes: int = 4 * GIB
    heavy_prior_bytes: int = 16 * GIB
    heavy_entries: frozenset = frozenset({"javac-8242022", "javac-8319461"})
    heavy_max_active: int = 2
    unknown_max_active_per_entry: int = 1
    serialize_by_entry: bool = False
    ramp_observe_seconds: float = 60.0
    psi_max_avg10: float = 25.0


# ---------------------------------------------------------------------------
# Task / group model
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class Task:
    source: str                 # "cdd" or "wdd"
    entry: str
    edir: str
    language: str
    experiment: str
    reducer: str
    repeat: int
    used_by: str = ""
    group: str = ""
    index: int = 0

    @property
    def group_key(self) -> Tuple[str, str, str]:
        # Repeats of one (entry, reducer) must run strictly serially.
        return (self.source, self.entry, self.reducer)

    @property
    def label(self) -> str:
        return f"{self.entry}/{self.reducer}/r{self.repeat}"


@dataclass
class TaskGroup:
    key: Tuple[str, str, str]
    tasks: List[Task]
    cursor: int = 0
    active: bool = False
    started: int = 0
    completed: int = 0

    def next_task(self) -> Optional[Task]:
        if self.active or self.cursor >= len(self.tasks):
            return None
        return self.tasks[self.cursor]

    def advance(self) -> None:
        self.completed += 1
        self.cursor += 1
        self.active = False


# ---------------------------------------------------------------------------
# Memory history / predictor
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class Prediction:
    peak_bytes: int
    kind: str                   # exact | entry | heavy_prior | unknown_prior
    known_entry: bool
    heavy: bool


@dataclass
class ActiveUsage:
    predicted_bytes: int
    current_bytes: int = 0
    observed_peak_bytes: int = 0
    over_predicted: bool = False


class MemoryPredictor:
    """Hierarchical peak-memory predictor.

    Order of evidence:
      1. exact ``(entry, reducer)`` historical maximum x safety factor;
      2. entry-wide historical maximum x safety factor x unseen-reducer factor;
      3. configured heavy-entry prior;
      4. conservative unknown-entry prior.
    """

    def __init__(self, history_path: Path, *, safety_factor: float = 1.25,
                 unseen_reducer_factor: float = 1.10,
                 unknown_prior_bytes: int = 4 * GIB,
                 heavy_prior_bytes: int = 16 * GIB,
                 heavy_entries: Iterable[str] = ()):
        self.history_path = Path(history_path)
        self.safety_factor = float(safety_factor)
        self.unseen_reducer_factor = float(unseen_reducer_factor)
        self.unknown_prior_bytes = int(unknown_prior_bytes)
        self.heavy_prior_bytes = int(heavy_prior_bytes)
        self.heavy_entries = set(heavy_entries)
        self.exact: Dict[Tuple[str, str], int] = {}
        self.entry_max: Dict[str, int] = {}
        self.entry_tasks: Dict[str, int] = {}
        self.records = 0
        self.load()

    def load(self) -> None:
        if not self.history_path.is_file():
            return
        for line in self.history_path.read_text(errors="replace").splitlines():
            line = line.strip()
            if not line:
                continue
            try:
                rec = json.loads(line)
            except Exception:
                continue
            entry = rec.get("entry")
            reducer = rec.get("reducer")
            peak = rec.get("peak_bytes")
            if not entry or not reducer or peak is None:
                continue
            try:
                peak = int(peak)
            except Exception:
                continue
            if peak <= 0:
                continue
            self.records += 1
            key = (entry, reducer)
            self.exact[key] = max(self.exact.get(key, 0), peak)
            self.entry_max[entry] = max(self.entry_max.get(entry, 0), peak)
            self.entry_tasks[entry] = self.entry_tasks.get(entry, 0) + 1

    def entry_known(self, entry: str) -> bool:
        return entry in self.entry_max

    def is_heavy(self, task: Task) -> bool:
        return task.entry in self.heavy_entries

    def predict(self, task: Task) -> Prediction:
        heavy = self.is_heavy(task)
        exact_peak = self.exact.get((task.entry, task.reducer))
        if exact_peak:
            peak = int(math.ceil(exact_peak * self.safety_factor))
            return Prediction(peak, "exact", True, heavy)
        entry_peak = self.entry_max.get(task.entry)
        if entry_peak:
            peak = int(math.ceil(entry_peak * self.safety_factor *
                                 self.unseen_reducer_factor))
            return Prediction(peak, "entry", True, heavy)
        if heavy:
            return Prediction(self.heavy_prior_bytes, "heavy_prior", False, True)
        return Prediction(self.unknown_prior_bytes, "unknown_prior", False, False)

    def record(self, task: Task, peak_bytes: int) -> None:
        peak_bytes = int(peak_bytes)
        if peak_bytes <= 0:
            return
        rec = {
            "ts": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
            "entry": task.entry,
            "reducer": task.reducer,
            "repeat": task.repeat,
            "source": task.source,
            "peak_bytes": peak_bytes,
        }
        self.history_path.parent.mkdir(parents=True, exist_ok=True)
        with self.history_path.open("a") as f:
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")
        key = (task.entry, task.reducer)
        self.exact[key] = max(self.exact.get(key, 0), peak_bytes)
        self.entry_max[task.entry] = max(self.entry_max.get(task.entry, 0), peak_bytes)
        self.entry_tasks[task.entry] = self.entry_tasks.get(task.entry, 0) + 1
        self.records += 1


# ---------------------------------------------------------------------------
# Admission policy
# ---------------------------------------------------------------------------
@dataclass
class AdmissionDecision:
    allowed: bool
    reason: str
    predicted_bytes: int
    growth_reserve_bytes: int = 0
    available_after_reserve_bytes: int = 0

    @property
    def prediction_kind(self) -> str:
        return self.reason


class AdmissionPolicy:
    """Memory-aware, exclusive-core task admission.

    No task is ever frozen or preempted.  A denied task stays queued; queue
    waiting does not enter a task's own timing because a slot/process is only
    created after admission.
    """

    def __init__(self, config, predictor: MemoryPredictor):
        self.c = config
        self.predictor = predictor

    @staticmethod
    def growth_reserve(active_usages: Iterable[ActiveUsage]) -> int:
        """Memory still expected to be consumed by already-running tasks."""
        total = 0
        for u in active_usages:
            total += max(0, int(u.predicted_bytes) - int(u.current_bytes))
        return total

    def decide(self, task: Task, *, now: float,
               active_tasks: Iterable[Task],
               active_usages: Dict[int, ActiveUsage],
               active_group_keys: Iterable[Tuple[str, str, str]],
               mem_available_bytes: int,
               psi_avg10: float,
               bootstrap_launches: int,
               ramp_gate_until: float) -> AdmissionDecision:
        active_tasks = list(active_tasks)
        active_group_keys = set(active_group_keys)
        pred = self.predictor.predict(task)
        active_total = len(active_tasks)

        def deny(reason: str, growth: int = 0, avail: int = 0) -> AdmissionDecision:
            return AdmissionDecision(False, reason, pred.peak_bytes, growth, avail)

        if active_total >= self.c.max_workers:
            return deny("slots_full")
        task_group_key = ((task.entry,) if getattr(self.c, "serialize_by_entry", False)
                          else task.group_key)
        if task_group_key in active_group_keys:
            return deny("group_active")
        heavy_active = sum(1 for t in active_tasks if t.entry in self.c.heavy_entries)
        if pred.heavy and heavy_active >= self.c.heavy_max_active:
            return deny("heavy_cap")

        # Reserve is kept free even during bootstrap.
        if mem_available_bytes < self.c.reserve_bytes:
            return deny("reserve_low")

        bootstrap = bootstrap_launches < self.c.initial_workers
        if bootstrap:
            # User-approved initial ramp floor: first N launches are admitted
            # without waiting for a memory prediction/observation window, but
            # still respect slots, heavy cap and reserve.
            return AdmissionDecision(True, "bootstrap", pred.peak_bytes)

        if now < ramp_gate_until:
            return deny("observing_ramp")

        active_entries = {t.entry for t in active_tasks}
        if (not self.predictor.entry_known(task.entry)
                and task.entry not in self.c.heavy_entries
                and task.entry in active_entries
                and sum(1 for t in active_tasks if t.entry == task.entry)
                >= self.c.unknown_max_active_per_entry):
            return deny("unknown_entry_probe")

        psi_limit = float(getattr(self.c, "psi_max_avg10", 25.0))
        if psi_avg10 >= psi_limit:
            return deny("psi_high")

        usages = [active_usages[t.index] for t in active_tasks if t.index in active_usages]
        # Active tasks that exceed their initial prediction have already had
        # their predicted value raised live by the scheduler; the growth
        # reserve below accounts for the new headroom requirement.  Do not
        # block ramp-up forever merely because the initial estimate was low.
        growth = self.growth_reserve(usages)
        avail = mem_available_bytes - self.c.reserve_bytes - growth
        if pred.peak_bytes > avail:
            return deny("insufficient_memory", growth, avail)
        return AdmissionDecision(True, "admitted", pred.peak_bytes, growth, avail)
