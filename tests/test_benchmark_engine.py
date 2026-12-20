import csv
import json
from pathlib import Path
import tempfile
import unittest

from benchmark_engine import (
    BenchmarkConfig, CHANNELS, export_results, percentile, run_suite,
)


class TestBenchmarkEngine(unittest.TestCase):
    def test_config_limits(self):
        for kwargs in (
            {"workers": 1}, {"workers": 21}, {"workers": True},
            {"messages_per_worker": 0}, {"messages_per_worker": 10001},
            {"payload_bytes": 7}, {"payload_bytes": 1025},
            {"timeout": float("nan")}, {"timeout": 0},
        ):
            with self.subTest(kwargs=kwargs), self.assertRaises(ValueError):
                BenchmarkConfig(**kwargs)

    def test_percentile(self):
        self.assertEqual(percentile([7], 0.95), 7)
        self.assertAlmostEqual(percentile([0, 10], 0.95), 9.5)
        self.assertEqual(percentile([3, 1, 2], 0.5), 2)

    def test_all_mechanisms_and_export(self):
        config = BenchmarkConfig(4, 32, 128, 15)
        rows = run_suite(config, repeats=1)
        self.assertEqual({r["mechanism"] for r in rows}, set(CHANNELS))
        for row in rows:
            with self.subTest(mechanism=row["mechanism"]):
                self.assertEqual(row["expected_messages"], 128)
                self.assertEqual(row["delivered_messages"], 128)
                self.assertEqual(row["delivery_rate_pct"], 100)
                self.assertGreater(row["throughput_msg_s"], 0)
                self.assertGreaterEqual(row["latency_mean_ms"], 0)
                self.assertGreaterEqual(row["latency_p99_ms"], row["latency_p95_ms"])
                self.assertGreater(row["sum_worker_sampled_peak_rss_mib"], 0)

        with tempfile.TemporaryDirectory() as directory:
            c, j = export_results(rows, Path(directory) / "report")
            self.assertEqual(json.loads(j.read_text(encoding="utf-8")), rows)
            with c.open(newline="", encoding="utf-8") as f:
                self.assertEqual(len(list(csv.DictReader(f))), 3)


if __name__ == "__main__":
    unittest.main()
