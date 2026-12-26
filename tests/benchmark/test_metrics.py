# SPDX-License-Identifier: MIT
import unittest

from metrics import summarize


class BenchmarkMetricsTest(unittest.TestCase):
    def setUp(self):
        # Two half-busy threads share a four-core server budget. A delayed
        # payload in the last second must not inflate steady-state goodput.
        self.samples = [
            dict(t=i * 250000, relay={"11": i * 125000000, "12": i * 125000000},
                 rss_kib=2048 if 4 <= i <= 12 else 8192)
            for i in range(17)
        ]
        self.lines = [
            "SEC 0 400000", "SEC 1 450000", "SEC 2 450000", "SEC 3 700000",
            "RESULT ok=1 ready=1 complete=1 bytes=2000000 frames=400 p99=2310 last_us=4000000",
        ]

    def result(self):
        return summarize(self.samples, self.lines, 0, 4, 1, 4, 4)

    def test_window_and_units(self):
        values = self.result()
        self.assertEqual(values["cpu_pct"], 25)
        self.assertEqual(values["rss_mib"], 2)
        self.assertEqual(values["p99_ms"], 2.31)
        self.assertEqual(values["goodput_mbps"], 3.6)

    def test_missing_fin_or_frames_fails_even_if_all_bytes_arrive(self):
        result = self.lines[-1]
        for field in ("complete=1", "frames=400"):
            with self.subTest(field=field), self.assertRaises(ValueError):
                self.lines[-1] = result.replace(field, field.split("=")[0] + "=0")
                self.result()

    def test_duplicate_second(self):
        self.lines.insert(1, self.lines[0])
        with self.assertRaises(ValueError):
            self.result()

    def test_missing_samples(self):
        del self.samples[6:10]
        with self.assertRaises(ValueError):
            self.result()

    def test_thread_churn(self):
        self.samples[12]["relay"]["13"] = 100
        with self.assertRaises(ValueError):
            self.result()


if __name__ == "__main__":
    unittest.main()
