# SPDX-License-Identifier: MIT
import argparse
from contextlib import redirect_stderr, redirect_stdout
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import quality
import run


class QualityTest(unittest.TestCase):
    def test_sparse_ids_and_automatic_placement(self):
        ids = quality.parse_ids("0,2-4,9,13")
        self.assertEqual(ids, [0, 2, 3, 4, 9, 13])
        groups = {0: {0, 9}, 9: {0, 9}, 2: {2, 15}, 3: {3}, 4: {4}, 13: {13}}
        cpus = quality.placement(groups, [2], None, None, 2)
        self.assertEqual(cpus["test"], [2, 0, 3, 4])
        # A sibling can be visible to /proc/stat but outside the process affinity.
        self.assertEqual(cpus["siblings"], [9, 15])

    def test_shared_core_and_duplicate_ids(self):
        groups = {0: {0, 5}, 2: {2}, 5: {0, 5}}
        with self.assertRaises(ValueError):
            quality.placement(groups, [0], 5, [2], 1)
        for bad in ("5,4-5", "7-2", "1-", "-1"):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                quality.parse_ids(bad)

    def test_no_smt(self):
        cpus = quality.placement({i: {i} for i in (1, 3, 7)}, None, None, None, 8)
        self.assertEqual(cpus["siblings"], [])
        self.assertEqual(cpus["test"], [3, 1, 7])
        self.assertFalse(quality.evaluate(self.samples(), cpus)["rejected_by"])

    @staticmethod
    def samples(busy=lambda cpu, i: 0):
        snapshots = []
        for i in range(33):
            cores = {}
            for cpu in (1, 3, 7, 12):
                used = busy(cpu, i)
                cores[cpu] = [used, 0, 0, 25 * i - used]
            snapshots.append({"cores": cores})
        return snapshots

    def test_sibling_burst_and_mean_are_separate(self):
        cpus = dict(test=[1, 3, 7], siblings=[12])
        burst = self.samples(lambda c, i: min(i, 4) * 4 if c == 12 else 0)
        steady = self.samples(lambda c, i: 2 * i if c == 12 else 0)
        rejected = quality.evaluate(burst, cpus)
        self.assertEqual(rejected["rejected_by"], ["smt"])
        self.assertEqual(rejected["smt_cpu"], 12)
        self.assertEqual(quality.evaluate(steady, cpus)["rejected_by"], ["smt_mean"])

    def test_machine_idle_and_topology_change(self):
        cpus = dict(test=[1, 3, 7], siblings=[12])
        samples = self.samples(lambda c, i: 5 * i if c != 12 else 0)
        self.assertEqual(quality.evaluate(samples, cpus)["rejected_by"], ["idle"])
        del samples[7]["cores"][1]
        with self.assertRaises(ValueError):
            quality.evaluate(samples, cpus)

    def test_wait_requires_two_consecutive_quiet_intervals(self):
        cpus = dict(test=[1, 3, 7], siblings=[12])
        ticks = self.samples(lambda c, i: 12 if c == 12 and i >= 8 else 0)
        with tempfile.TemporaryDirectory() as tmp, patch("quality.time.sleep"), \
                patch("quality.cpu_ticks", side_effect=[s["cores"] for s in ticks[::4]]):
            log = Path(tmp) / "waiting.jsonl"
            quality.wait_idle(cpus, 10, log)
            self.assertEqual(len(log.read_text().splitlines()), 4)

    def test_wait_is_bounded(self):
        with tempfile.TemporaryDirectory() as tmp, patch("quality.time.sleep"), \
                patch("quality.time.monotonic", side_effect=[0, 0, 1, 2]), \
                patch("quality.cpu_ticks", side_effect=[{1: [i, 0, 0, 0]} for i in range(3)]):
            with self.assertRaises(TimeoutError):
                quality.wait_idle(dict(test=[1], siblings=[]), 2, Path(tmp) / "waiting.jsonl")

    def test_variation_treats_single_run_as_unchecked(self):
        self.assertEqual(quality.variation([{}]), ({}, []))
        data = [dict(cpu_pct=10, p99_ms=v) for v in (1, 1, 2)]
        self.assertEqual(quality.variation(data)[1], ["p99_ms"])


class SweepTest(unittest.TestCase):
    def test_separate_presets_and_invalid_levels(self):
        with patch("run.topology", return_value={i: {i} for i in range(16)}), \
                patch("run.os.sched_getaffinity", create=True), redirect_stderr(io.StringIO()):
            for rate, levels in [(4, [8, 32, 64, 128, 192, 256, 384, 512]),
                                 (16, [8, 16, 32, 64, 80, 128, 192, 256])]:
                with patch("sys.argv", ["run", "--bitrate", str(rate), "--scale"]):
                    self.assertEqual(run.options()[1], levels)
            for bad in ("8 --scale", "4 --subscribers 8,8", "4 --scale --repeat 1",
                        "16 --subscribers 8,4", "4 --subscribers 0"):
                with patch("sys.argv", ["run", "--bitrate", *bad.split()]), self.assertRaises(SystemExit):
                    run.options()

    @staticmethod
    def attempt(cpu=10, p99=1, reject=False):
        return (dict(cpu_pct=cpu, p99_ms=p99, rss_mib=30, goodput_mbps=32, last_us=7990000),
                dict(rejected_by=["smt"] if reject else []))

    def level(self, attempts):
        args = argparse.Namespace(subscribers=8, bitrate=4, duration=8, repeat=3,
                                  idle_timeout=5, max_retries=1)
        with tempfile.TemporaryDirectory() as tmp, patch("run.wait_idle"), \
                patch("run.run", side_effect=attempts), redirect_stdout(io.StringIO()):
            return run.benchmark_level(args, None, Path(tmp), {})

    def test_exclude_interference_and_recalculate_cv_once(self):
        row = self.level([self.attempt(90, reject=True), self.attempt(11)] + [self.attempt()] * 4)
        self.assertEqual((row["accepted"], row["rejected"], row["status"]), (5, 1, "stable"))
        self.assertGreater(row["initial_cv_pct"]["cpu_pct"], 5)
        self.assertLess(row["cpu_cv_pct"], 5)
        self.assertEqual(row["cpu_pct"], 10)

    def test_unstable_level_remains_visible(self):
        row = self.level([self.attempt(p99=v) for v in (1, 1, 2, 1, 1)])
        self.assertEqual((row["status"], row["alerts"]), ("unstable", ["p99_ms"]))

    def test_reports_are_separate_and_do_not_hide_unstable_levels(self):
        with tempfile.TemporaryDirectory() as tmp, patch("run.prepare"), patch("run.wait_idle"), \
                patch.multiple(run, SERVER=Path(__file__), LIB=Path(__file__), CLIENT=Path(__file__)), \
                redirect_stdout(io.StringIO()):
            root = Path(tmp)
            args = argparse.Namespace(bitrate=4, duration=8, repeat=3, output=root,
                                      idle_timeout=5, max_retries=1)
            attempts = [self.attempt(p99=v) for v in (1, 2, 1, 1, 1)]
            for _ in range(3):
                result, quality_data = self.attempt()
                result["goodput_mbps"] = 64
                attempts.append((result, quality_data))
            with patch("run.run", side_effect=attempts), self.assertRaises(SystemExit):
                run.sweep(args, [8, 16], {})
            report = json.loads((root / "4M/summary.json").read_text())
            self.assertEqual([r["status"] for r in report], ["unstable", "stable"])
            self.assertEqual(len((root / "4M/summary.csv").read_text().splitlines()), 3)
            args.bitrate = 16
            with patch("run.run", return_value=self.attempt()):
                run.sweep(args, [2], {})
                with self.assertRaises(FileExistsError):
                    run.sweep(args, [2], {})
            self.assertTrue((root / "16M/n-2/summary.json").is_file())
            self.assertEqual(json.loads((root / "4M/summary.json").read_text()), report)

    def test_real_failure_does_not_trigger_environment_retry(self):
        with self.assertRaisesRegex(RuntimeError, "delivery"):
            self.level([self.attempt(p99=30, reject=True)])
        with self.assertRaisesRegex(RuntimeError, "retry limit"):
            self.level([self.attempt(reject=True)] * 2)


if __name__ == "__main__":
    unittest.main()
