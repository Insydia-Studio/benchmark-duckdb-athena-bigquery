"""Exercise the published scripts without DuckDB, data services or credentials."""

import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[1]
R2 = "run_duckdb_r2_benchmark.py"
WIDE = "run_duckdb_wide_scan_benchmark.py"


class ReproductionTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.work = Path(temp.name)
        self.repo = self.work / "benchmark"
        # Don't pick up ignored reports or scripts/results from a previous run.
        for folder, pattern in (("scripts", "*.py"), ("results", "*.csv")):
            dest = self.repo / folder
            dest.mkdir(parents=True)
            for source in (ROOT / folder).glob(pattern):
                shutil.copyfile(source, dest / source.name)

    def run_script(self, script, *args, settings=None):
        env = {k: v for k, v in os.environ.items() if not k.startswith("R2_")}
        env["TMPDIR"] = str(self.work)
        env.update(settings or {})
        return subprocess.run(
            [sys.executable, "-E", "-S", "-B", self.repo / "scripts" / script, *args],
            cwd=self.work, env=env, text=True, capture_output=True, timeout=15,
        )

    def report(self, name):
        return json.loads((self.repo / "scripts" / "content" / name).read_text())

    def test_core_analysis(self):
        result = self.run_script("analyze_all_results.py")
        self.assertEqual(result.returncode, 0, result.stderr)
        report = self.report("analysis_summary.json")
        self.assertIn(report["tables"]["platform_comparison"], result.stdout)
        self.assertEqual(
            {p: stats["warm_stats"]["median"] for p, stats in report["platforms"].items()},
            {"duckdb_local": 1725.52, "duckdb_r2": 1898.92, "bigquery": 2769.43, "athena": 3087.33},
        )

    def test_consolidated_table_matches_readme(self):
        result = self.run_script("consolidate_results.py")
        self.assertEqual(result.returncode, 0, result.stderr)
        table = (ROOT / "README.md").read_text().split("## Results Summary\n\n")[1].split("\n\n")[0]
        self.assertIn(table, result.stdout)
        report = self.report("consolidated_summary.json")
        self.assertEqual(
            {p: stats["total_queries"] for p, stats in report["combined"].items()},
            {"duckdb_local": 672, "duckdb_r2": 672, "bigquery": 208, "athena": 212},
        )

    def test_help_without_r2_settings(self):
        for script in (R2, WIDE):
            with self.subTest(script=script):
                result = self.run_script(script, "--help")
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertIn("usage:", result.stdout)

    def test_wide_scan_requires_duckdb_before_starting(self):
        result = self.run_script(WIDE, "--backend", "local")
        self.assertEqual(result.returncode, 2, result.stderr)
        self.assertIn("pip install duckdb", result.stderr)
        self.assertEqual(result.stdout, "")

    def test_incomplete_settings_stop_before_a_run(self):
        names = ("R2_ENDPOINT", "R2_ACCESS_KEY_ID", "R2_SECRET_ACCESS_KEY", "R2_BUCKET")
        for command in ((R2,), (WIDE, "--backend", "r2"), (WIDE, "--backend", "both")):
            for missing in names:
                with self.subTest(command=command, missing=missing):
                    settings = {key: "placeholder" if key != missing else "" for key in names}
                    result = self.run_script(*command, settings=settings)
                    self.assertEqual(result.returncode, 2, result.stderr)
                    self.assertIn(missing, result.stderr)
                    self.assertEqual(result.stdout, "")
