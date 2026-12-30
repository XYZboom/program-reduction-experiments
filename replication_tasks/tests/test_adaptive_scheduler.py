#!/usr/bin/env python3
"""Offline unit tests for the adaptive memory-gated scheduler."""
import os
import sys
import tempfile
import unittest
from pathlib import Path

TASKS_DIR = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(TASKS_DIR))

from adaptive_core import (  # noqa: E402
    ActiveUsage, AdmissionPolicy, AdaptiveConfig, GIB, MemoryPredictor, Task,
)


def mk_task(entry="rust-164141", reducer="cdd_hdd_ddmin", repeat=1,
            source="cdd", index=0):
    return Task(source=source, entry=entry, edir=f"/tmp/{entry}",
                language="rust", experiment="CDD", reducer=reducer,
                repeat=repeat, used_by="CDD", index=index)


class PredictorTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.hist = Path(self.tmp.name) / "history.jsonl"

    def tearDown(self):
        self.tmp.cleanup()

    def test_unknown_and_heavy_priors(self):
        p = MemoryPredictor(self.hist, unknown_prior_bytes=4 * GIB,
                            heavy_prior_bytes=16 * GIB,
                            heavy_entries={"javac-8242022"},
                            safety_factor=1.25)
        t = mk_task()
        pr = p.predict(t)
        self.assertEqual(pr.peak_bytes, 4 * GIB)
        self.assertFalse(pr.known_entry)
        self.assertEqual(pr.kind, "unknown_prior")
        h = mk_task(entry="javac-8242022")
        pr = p.predict(h)
        self.assertEqual(pr.peak_bytes, 16 * GIB)
        self.assertEqual(pr.kind, "heavy_prior")
        self.assertTrue(pr.heavy)

    def test_exact_entry_and_persistence(self):
        p = MemoryPredictor(self.hist, safety_factor=1.25,
                            unseen_reducer_factor=1.10,
                            unknown_prior_bytes=4 * GIB,
                            heavy_prior_bytes=16 * GIB,
                            heavy_entries={"javac-8242022"})
        t = mk_task()
        p.record(t, 1000)
        self.assertTrue(p.entry_known("rust-164141"))
        self.assertEqual(p.predict(t).peak_bytes, int(1000 * 1.25 + 0.999))
        self.assertEqual(p.predict(t).kind, "exact")
        other = mk_task(reducer="cdd_hdd_cdd")
        self.assertEqual(p.predict(other).peak_bytes,
                         int(1000 * 1.25 * 1.10 + 0.999))
        self.assertEqual(p.predict(other).kind, "entry")
        p2 = MemoryPredictor(self.hist, safety_factor=1.25,
                             unseen_reducer_factor=1.10,
                             unknown_prior_bytes=4 * GIB,
                             heavy_prior_bytes=16 * GIB)
        self.assertEqual(p2.exact[("rust-164141", "cdd_hdd_ddmin")], 1000)

    def test_record_keeps_maximum(self):
        p = MemoryPredictor(self.hist)
        t = mk_task()
        p.record(t, 500)
        p.record(t, 300)
        self.assertEqual(p.exact[("rust-164141", "cdd_hdd_ddmin")], 500)
        self.assertEqual(p.entry_max["rust-164141"], 500)


class PolicyTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.hist = Path(self.tmp.name) / "history.jsonl"
        self.cfg = AdaptiveConfig(
            max_workers=8, initial_workers=4, reserve_bytes=8 * GIB,
            safety_factor=1.25, unknown_prior_bytes=4 * GIB,
            heavy_prior_bytes=16 * GIB,
            heavy_entries=frozenset({"javac-8242022", "javac-8319461"}),
            heavy_max_active=2, unknown_max_active_per_entry=1,
            ramp_observe_seconds=60.0, psi_max_avg10=25.0)
        self.p = MemoryPredictor(self.hist, safety_factor=1.25,
                                 unknown_prior_bytes=4 * GIB,
                                 heavy_prior_bytes=16 * GIB,
                                 heavy_entries=self.cfg.heavy_entries)
        self.policy = AdmissionPolicy(self.cfg, self.p)

    def tearDown(self):
        self.tmp.cleanup()

    def decide(self, task, now=1000.0, active=(), usages=None,
               bootstrap=4, gate=0.0, avail=50 * GIB, psi=0.0):
        return self.policy.decide(
            task, now=now, active_tasks=active,
            active_usages=usages or {}, active_group_keys=[t.group_key for t in active],
            mem_available_bytes=avail, psi_avg10=psi,
            bootstrap_launches=bootstrap, ramp_gate_until=gate)

    def test_bootstrap_allows_four_same_unknown_entry(self):
        active = []
        usages = {}
        for i in range(4):
            t = mk_task(reducer=f"r{i}", index=i)
            dec = self.decide(t, active=active, usages=usages, bootstrap=i)
            self.assertTrue(dec.allowed, dec)
            self.assertEqual(dec.reason, "bootstrap")
            active.append(t)
            usages[t.index] = ActiveUsage(dec.predicted_bytes, 0)
        self.assertEqual(len(active), 4)

    def test_observation_gate_blocks_fifth(self):
        active = [mk_task(reducer=f"r{i}", index=i) for i in range(4)]
        usages = {t.index: ActiveUsage(4 * GIB, 0) for t in active}
        t = mk_task(reducer="r5", index=5)
        dec = self.decide(t, now=1000, active=active, usages=usages,
                          bootstrap=4, gate=1060)
        self.assertFalse(dec.allowed)
        self.assertEqual(dec.reason, "observing_ramp")

    def test_known_entry_ramp_after_gate(self):
        self.p.record(mk_task(), 100 * (1 << 20))  # 100 MiB
        active = [mk_task(reducer=f"r{i}", index=i) for i in range(4)]
        usages = {t.index: ActiveUsage(125 * (1 << 20), 50 * (1 << 20)) for t in active}
        t = mk_task(reducer="new", index=5)
        dec = self.decide(t, now=1100, active=active, usages=usages,
                          bootstrap=4, gate=1060)
        self.assertTrue(dec.allowed, dec)

    def test_unknown_probe_blocks_second_same_entry_after_bootstrap(self):
        active = [mk_task(reducer="r0", index=0)]
        usages = {0: ActiveUsage(4 * GIB, 0)}
        t = mk_task(reducer="r1", index=1)
        dec = self.decide(t, now=1100, active=active, usages=usages,
                          bootstrap=4, gate=1000)
        self.assertFalse(dec.allowed)
        self.assertEqual(dec.reason, "unknown_entry_probe")

    def test_reserve_and_psi(self):
        t = mk_task()
        dec = self.decide(t, bootstrap=4, avail=7 * GIB)
        self.assertFalse(dec.allowed)
        self.assertEqual(dec.reason, "reserve_low")
        dec = self.decide(t, bootstrap=4, psi=30.0)
        self.assertFalse(dec.allowed)
        self.assertEqual(dec.reason, "psi_high")

    def test_growth_reserve_blocks_insufficient_memory(self):
        self.p.record(mk_task(), 100 * (1 << 20))
        active = [mk_task(reducer="r0", index=0)]
        # active predicted 125 MiB, current 0 -> 125 MiB still reserved
        usages = {0: ActiveUsage(125 * (1 << 20), 0)}
        t = mk_task(reducer="r1", index=1)
        # available after reserve is 1 MiB; growth reserve 125 MiB
        dec = self.decide(t, active=active, usages=usages,
                          bootstrap=4, gate=0, avail=8 * GIB + (1 << 20))
        self.assertFalse(dec.allowed)
        self.assertEqual(dec.reason, "insufficient_memory")

    def test_over_predicted_does_not_block_when_memory_is_safe(self):
        self.p.record(mk_task(), 100 * (1 << 20))
        active = [mk_task(reducer="r0", index=0)]
        # Scheduler recalibrates active predicted upward from current memory.
        usages = {0: ActiveUsage(125 * (1 << 20), 80 * (1 << 20), over_predicted=True)}
        t = mk_task(reducer="r1", index=1)
        dec = self.decide(t, active=active, usages=usages,
                          bootstrap=4, gate=0, avail=50 * GIB)
        self.assertTrue(dec.allowed, dec)

    def test_recalibrated_growth_reserve_accounts_for_headroom(self):
        self.p.record(mk_task(), 100 * (1 << 20))
        active = [mk_task(reducer="r0", index=0)]
        usages = {0: ActiveUsage(500 * (1 << 20), 400 * (1 << 20))}
        t = mk_task(reducer="r1", index=1)
        # available after reserve = 500 MiB - 125 MiB growth = 375 MiB;
        # task prediction is 125 MiB, so still admitted.
        dec = self.decide(t, active=active, usages=usages,
                          bootstrap=4, gate=0, avail=8 * GIB + 500 * (1 << 20))
        self.assertTrue(dec.allowed, dec)
        # With only 200 MiB headroom: growth 100 MiB + predicted 137.5 MiB > 200 -> deny.
        dec = self.decide(t, active=active, usages=usages,
                          bootstrap=4, gate=0, avail=8 * GIB + 200 * (1 << 20))
        self.assertFalse(dec.allowed)
        self.assertEqual(dec.reason, "insufficient_memory")

    def test_heavy_cap(self):
        h1 = mk_task(entry="javac-8242022", reducer="r0", index=0)
        h2 = mk_task(entry="javac-8242022", reducer="r1", index=1)
        active = [h1, h2]
        usages = {0: ActiveUsage(16 * GIB, 0), 1: ActiveUsage(16 * GIB, 0)}
        h3 = mk_task(entry="javac-8242022", reducer="r2", index=2)
        dec = self.decide(h3, active=active, usages=usages,
                          bootstrap=4, gate=0, avail=60 * GIB)
        self.assertFalse(dec.allowed)
        self.assertEqual(dec.reason, "heavy_cap")

    def test_group_active_blocks_repeat(self):
        active = [mk_task(index=0)]
        t = mk_task(repeat=2, index=1)
        dec = self.decide(t, active=active,
                          usages={0: ActiveUsage(4 * GIB, 0)},
                          bootstrap=4, gate=0)
        self.assertFalse(dec.allowed)
        self.assertEqual(dec.reason, "group_active")

    def test_serialize_by_entry_blocks_other_reducer(self):
        cfg = AdaptiveConfig(
            max_workers=8, initial_workers=4, reserve_bytes=8 * GIB,
            unknown_prior_bytes=4 * GIB, heavy_prior_bytes=16 * GIB,
            heavy_entries=frozenset({"javac-8242022", "javac-8319461"}),
            serialize_by_entry=True)
        pred = MemoryPredictor(self.hist, heavy_entries=cfg.heavy_entries)
        pol = AdmissionPolicy(cfg, pred)
        a0 = mk_task(reducer="r0", index=0)
        a1 = mk_task(reducer="r1", index=1)
        dec = pol.decide(a1, now=1000.0, active_tasks=[a0],
                         active_usages={0: ActiveUsage(4 * GIB, 0)},
                         active_group_keys=[(a0.entry,)],
                         mem_available_bytes=50 * GIB, psi_avg10=0.0,
                         bootstrap_launches=4, ramp_gate_until=0.0)
        self.assertFalse(dec.allowed)
        self.assertEqual(dec.reason, "group_active")

    def test_slots_full(self):
        active = [mk_task(entry=f"e{i}", reducer="r", index=i) for i in range(8)]
        t = mk_task(entry="new", reducer="r", index=9)
        dec = self.decide(t, active=active,
                          usages={i: ActiveUsage(4 * GIB, 0) for i in range(8)},
                          bootstrap=20, gate=0, avail=60 * GIB)
        self.assertFalse(dec.allowed)
        self.assertEqual(dec.reason, "slots_full")


class TaskBuilderTests(unittest.TestCase):
    def test_matrix_counts_and_javac_deferred(self):
        import run_adaptive_cached as r
        tasks = r.build_all_tasks()
        self.assertEqual(len(tasks), 1210)
        self.assertEqual(sum(1 for t in tasks if t.source == "cdd"), 440)
        self.assertEqual(sum(1 for t in tasks if t.source == "wdd"), 770)
        self.assertEqual(len({t.entry for t in tasks}), 35)
        # javac entries were deferred to the end (both appear only in tail).
        tail_entries = {t.entry for t in tasks[-12:]}
        self.assertEqual(tail_entries, {"javac-8319461"})
        # Same (entry, reducer) repeats are consecutive and ordered.
        seen = {}
        for t in tasks:
            key = (t.source, t.entry, t.reducer)
            seen.setdefault(key, []).append(t.repeat)
        for key, reps in seen.items():
            self.assertEqual(reps, list(range(1, len(reps) + 1)), key)
        # Every group is contiguous in the combined task order.
        order = [t.group_key for t in tasks]
        compressed = [x for i, x in enumerate(order) if i == 0 or x != order[i - 1]]
        self.assertEqual(len(compressed), len(set(compressed)))

    def test_slots_are_core_pairs(self):
        cfg = AdaptiveConfig(max_workers=8, oracle_cpu_base=8, reducer_cpu_base=24)
        for i in range(8):
            self.assertEqual(cfg.oracle_cpu_base + i, 8 + i)
            self.assertEqual(cfg.reducer_cpu_base + i, 24 + i)


if __name__ == "__main__":
    unittest.main()
