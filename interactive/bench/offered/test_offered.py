"""Deterministic controls. Set DDIR_TEST_SERVER for the server checks."""
import json
import os
import subprocess
import sys
import unittest
from pathlib import Path
from types import SimpleNamespace

import offered


class OfferedTests(unittest.TestCase):
    def test_permutation(self):
        for pattern in ["sequential", "scatter", "mixed"]:
            keys = [offered.key(i, 256, pattern) for i in range(256)]
            self.assertEqual(sorted(keys), list(range(256)))

    def test_group_keeps_timestamps(self):
        opts = SimpleNamespace(query="join", times=3, keys=1, size=8,
                               pattern="mixed", mode="group")
        grouped = list(offered.offers(opts))
        opts.mode = "open"
        for t, (one, many) in enumerate(zip(offered.offers(opts), grouped), 1):
            self.assertIn(f"time={t} ".encode(), many)
            seal = f"s seal g 1 {t + 1}\n".encode()
            self.assertTrue(one.endswith(seal))
            self.assertEqual(many, one if t == 3 else one[:-len(seal)])

    def test_frontier_jump(self):
        stamps = [(0, 1000, 2000), (1000, 2000, 3000), (2000, 3000, 4000)]
        stats = offered.summarize(stamps, [(3, 7000), (4, 12000)], 4)
        self.assertEqual(stats["probes_per_s"], 1_000_000)
        self.assertEqual(stats["scheduled_us"]["p50"], 7)
        self.assertEqual(stats["from_send_us"]["p99"], 9)
        self.assertEqual(stats["peak_pending_times"], 3)
        self.assertEqual(stats["drain_ms"], .008)
        with self.assertRaises(ValueError):
            offered.summarize(stamps, [(3, 7000)], 4)

    @unittest.skipUnless(os.getenv("DDIR_TEST_SERVER"), "set DDIR_TEST_SERVER")
    def test_server(self):
        for query in offered.PROGRAMS:
            for mode, times, interval in [
                ("open", 1, 0), ("open", 16, 0), ("open", 16, 125),
                ("closed", 16, 0), ("group", 16, 0), ("wait", 16, 0),
            ]:
                with self.subTest(query=query, mode=mode, times=times, interval=interval):
                    output = subprocess.check_output([
                        sys.executable, str(Path(offered.__file__)), os.environ["DDIR_TEST_SERVER"],
                        "--query", query, "--mode", mode, "--interval-us", str(interval),
                        "--workers", "2", "--size", "1024", "--pattern", "mixed",
                        "--times", str(times), "--keys", "16", "--timeout", "10",
                    ])
                    stats = json.loads(output)
                    self.assertEqual(stats["times"], times)
                    self.assertGreater(stats["probes_per_s"], 0)
                    if mode in ("wait", "closed"):
                        self.assertEqual(stats["peak_pending_times"], 1)


if __name__ == "__main__":
    unittest.main()
