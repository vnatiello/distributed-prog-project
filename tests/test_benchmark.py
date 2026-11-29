# tests/test_benchmark.py
#
# Checks that the benchmark pipeline behind the paper's results still produces every output file.

import contextlib
import csv
import io
import tempfile
import unittest
from pathlib import Path

from experiments import run_benchmarks

class BenchmarkTest(unittest.TestCase):
    def test_small_run_writes_every_output(self):
        # The paper's tables come from these files, so even a tiny run must produce all of them.
        args = ["--sizes", "5", "--workers", "1", "--repeats", "1"]

        with tempfile.TemporaryDirectory() as out:
            with contextlib.redirect_stdout(io.StringIO()):
                run_benchmarks.main(args + ["--output", out])

            files = sorted(path.name for (path) in Path(out).iterdir())
            with open(Path(out) / "pagerank_summary.csv", newline="") as f:
                summary = list(csv.DictReader(f))

        self.assertEqual(files, [
            "pagerank_environment.json",
            "pagerank_raw.csv",
            "pagerank_speedups.csv",
            "pagerank_summary.csv",
        ])
        self.assertEqual(
            sorted(row["algorithm"] for (row) in summary),
            ["baseline", "cached_iterative", "integrated", "iterative"],
        )
        self.assertTrue(all(row["all_converged"] == "True" for (row) in summary))