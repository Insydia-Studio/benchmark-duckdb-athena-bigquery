"""Exercise the published scripts without DuckDB, data services or credentials."""

import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch


ROOT = Path(__file__).resolve().parents[1]
README = (ROOT / "README.md").read_text()
R2 = "run_duckdb_r2_benchmark.py"
WIDE = "run_duckdb_wide_scan_benchmark.py"
R2_SETTINGS = dict.fromkeys(
    ("R2_ENDPOINT", "R2_ACCESS_KEY_ID", "R2_SECRET_ACCESS_KEY", "R2_BUCKET"), "placeholder"
)


class ReproductionTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.work = Path(temp.name).resolve()
        self.repo = self.work / "benchmark"
        # Copy only the published CSVs, even if a reader has run new benchmarks.
        for folder, pattern in (("scripts", "*.py"), ("results", "*.csv")):
            dest = self.repo / folder
            dest.mkdir(parents=True)
            for source in (ROOT / folder).glob(pattern):
                if folder == "results" and source.name not in README:
                    continue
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
            {
                "duckdb_local": 1725.52,
                "duckdb_r2": 1898.92,
                "bigquery": 2769.43,
                "athena": 3087.33,
                "ceta_api": 3835.45,
            },
        )
        self.assertEqual(report["platforms"]["ceta_api"]["warm_exec_stats"]["median"], 2877.31)

    def test_consolidated_table_matches_readme(self):
        result = self.run_script("consolidate_results.py")
        self.assertEqual(result.returncode, 0, result.stderr)
        table = README.split("## Results Summary\n\n")[1].split("\n\n")[0]
        self.assertIn(table, result.stdout)
        report = self.report("consolidated_summary.json")
        self.assertEqual(
            {p: stats["total_queries"] for p, stats in report["combined"].items()},
            {"duckdb_local": 672, "duckdb_r2": 672, "bigquery": 208, "athena": 212, "ceta_api": 224},
        )
        self.assertEqual(report["combined"]["ceta_api"]["warm_median"], 4806.0)
        self.assertEqual(report["combined"]["ceta_api"]["warm_exec_median"], 3332.0)

    def test_cloud_runners_save_to_the_analysis_directory(self):
        published = next((self.repo / "results").glob("wide_scan_bigquery_*.csv"))
        os.utime(published, (1, 1))
        with patch.object(sys, "path", [str(self.repo / "scripts"), *sys.path]), patch.dict(
            sys.modules, {"boto3": None, "google.cloud": None}
        ):
            import run_cloud_benchmark as cloud
            import run_wide_scan_benchmark as wide

            self.assertEqual(cloud.RESULTS_DIR, self.repo / "results")
            self.assertEqual(wide.RESULTS_DIR, cloud.RESULTS_DIR)
            row = wide.BenchmarkResult("bigquery", "Q43", "wide_scan", 1, False, 321)
            saved = wide.save_results([row], "bigquery")
            self.assertEqual(saved.parent, cloud.RESULTS_DIR)

        result = self.run_script("consolidate_results.py")
        self.assertEqual(result.returncode, 0, result.stderr)
        report = self.report("consolidated_summary.json")
        self.assertEqual(report["original"]["bigquery_wide"]["warm_median"], 321)
        self.assertEqual(report["combined"]["bigquery"]["total_queries"], 169)

    def test_consolidation_keeps_wide_scans_from_the_old_directory(self):
        run_dir = self.repo / "scripts" / "results"
        run_dir.mkdir()
        published = next((self.repo / "results").glob("wide_scan_athena_*.csv"))
        os.utime(published, (1, 1))
        latest = run_dir / "wide_scan_athena_20260128_140000.csv"
        latest.write_text("platform,query_id,is_cold_start,latency_ms\nathena,Q43,False,123\n")
        older = run_dir / "wide_scan_bigquery_20260120_080000.csv"
        older.write_text("platform,query_id,is_cold_start,latency_ms\nbigquery,Q43,False,456\n")
        os.utime(older, (1, 1))

        result = self.run_script("consolidate_results.py")
        self.assertEqual(result.returncode, 0, result.stderr)
        report = self.report("consolidated_summary.json")
        self.assertEqual(report["original"]["athena_wide"]["warm_median"], 123)
        self.assertEqual(report["combined"]["athena"]["total_queries"], 169)
        self.assertEqual(report["combined"]["bigquery"]["total_queries"], 208)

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

    def test_complete_r2_settings_reach_the_duckdb_check(self):
        result = self.run_script(WIDE, "--backend", "r2", settings=R2_SETTINGS)
        self.assertEqual(result.returncode, 2, result.stderr)
        self.assertIn("pip install duckdb", result.stderr)
        self.assertEqual(result.stdout, "")

    def test_incomplete_settings_stop_before_a_run(self):
        for command in ((R2,), (WIDE, "--backend", "r2"), (WIDE, "--backend", "both")):
            for missing in R2_SETTINGS:
                with self.subTest(command=command, missing=missing):
                    settings = {**R2_SETTINGS, missing: ""}
                    result = self.run_script(*command, settings=settings)
                    self.assertEqual(result.returncode, 2, result.stderr)
                    self.assertIn(missing, result.stderr)
                    self.assertEqual(result.stdout, "")
