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
        # Elapsed execution stats apply to Athena and Ceta API; BigQuery records slot-ms separately.
        self.assertEqual(report["platforms"]["ceta_api"]["warm_exec_stats"]["median"], 2877.31)
        self.assertEqual(report["platforms"]["athena"]["warm_exec_stats"]["median"], 2466.0)
        self.assertNotIn("warm_exec_stats", report["platforms"]["bigquery"])
        self.assertEqual(report["platforms"]["bigquery"]["warm_slot_ms_stats"]["median"], 75871.0)

        # Hosted timing breakdown fields are loaded and Core row reproduces README verbatim.
        self.assertEqual(report["platforms"]["ceta_api"]["warm_complete_stats"]["median"], 3566.52)
        self.assertEqual(report["platforms"]["ceta_api"]["warm_queue_stats"]["median"], 66.3)
        self.assertEqual(report["platforms"]["ceta_api"]["warm_download_stats"]["median"], 262.27)
        hosted_table = README.split("## Hosted API Timing Breakdown (Ceta Research API)\n\n")[1].split("\n\n")[1]
        core_hosted_table = "\n".join(hosted_table.splitlines()[:3])
        self.assertEqual(report["tables"]["hosted_timing_breakdown"], core_hosted_table)
        self.assertIn(core_hosted_table, result.stdout)

    def test_consolidated_table_matches_readme(self):
        result = self.run_script("consolidate_results.py")
        self.assertEqual(result.returncode, 0, result.stderr)
        results_table = README.split("## Results Summary\n\n")[1].split("\n\n")[0]
        hosted_table = README.split("## Hosted API Timing Breakdown (Ceta Research API)\n\n")[1].split("\n\n")[1]
        self.assertIn(results_table, result.stdout)
        self.assertIn(hosted_table, result.stdout)
        # Results Summary stays the last table printed by consolidate_results.py.
        self.assertGreater(result.stdout.rfind(results_table), result.stdout.rfind(hosted_table))

        report = self.report("consolidated_summary.json")
        self.assertEqual(report["tables"]["hosted_timing_breakdown"], hosted_table)
        self.assertEqual(
            {p: stats["total_queries"] for p, stats in report["combined"].items()},
            {"duckdb_local": 672, "duckdb_r2": 672, "bigquery": 208, "athena": 212, "ceta_api": 224},
        )
        self.assertEqual(report["combined"]["ceta_api"]["warm_median"], 4806.0)
        self.assertEqual(report["combined"]["ceta_api"]["warm_exec_median"], 3332.0)
        self.assertNotIn("warm_exec_median", report["combined"]["bigquery"])
        self.assertEqual(report["combined"]["bigquery"]["warm_slot_ms_median"], 75871.0)

    def test_unsettled_ceta_costs_excluded_from_averages_in_both_reports(self):
        core_csv = self.repo / "results" / "ceta_api_benchmark_20261230_161206.csv"
        wide_csv = self.repo / "results" / "wide_scan_ceta_api_20261230_163653.csv"
        header = (
            "platform,query_id,query_category,run_number,is_cold_start,latency_ms,"
            "complete_latency_ms,download_ms,execution_time_ms,queue_time_ms,"
            "server_total_ms,poll_count,bytes_scanned,bytes_billed,result_bytes,"
            "rows_returned,calculated_cost,cost_status,result_format,error,timestamp\n"
        )
        core_csv.write_text(
            header
            + "ceta_api,Q01,scan,1,False,400.0,300.0,100.0,200.0,40.0,240.0,1,0,0,100,10,0.02,settled,parquet,,2026-12-30T16:12:00Z\n"
            + "ceta_api,Q02,scan,1,False,600.0,500.0,100.0,300.0,50.0,350.0,1,0,0,100,10,0.0,pending,parquet,,2026-12-30T16:12:05Z\n"
        )
        wide_csv.write_text(
            header
            + "ceta_api,Q43,wide_scan,1,False,800.0,700.0,100.0,500.0,60.0,560.0,1,0,0,100,10,,pending,parquet,,2026-12-30T16:36:00Z\n"
        )

        core_res = self.run_script("analyze_all_results.py")
        self.assertEqual(core_res.returncode, 0, core_res.stderr)
        core_report = self.report("analysis_summary.json")
        # Both successful runs count for latency; only the settled row counts for cost.
        self.assertEqual(core_report["platforms"]["ceta_api"]["warm_stats"]["median"], 500.0)
        self.assertEqual(core_report["costs"]["ceta_api"]["total_cost"], 0.02)
        self.assertEqual(core_report["costs"]["ceta_api"]["avg_cost_per_query"], 0.02)
        self.assertEqual(core_report["costs"]["ceta_api"]["settled_cost_queries"], 1)
        self.assertEqual(core_report["costs"]["ceta_api"]["unsettled_cost_queries"], 1)
        self.assertIn("pending cost settlement", core_res.stdout)

        cons_res = self.run_script("consolidate_results.py")
        self.assertEqual(cons_res.returncode, 0, cons_res.stderr)
        cons_report = self.report("consolidated_summary.json")
        self.assertEqual(cons_report["combined"]["ceta_api"]["warm_median"], 600.0)
        self.assertEqual(cons_report["combined"]["ceta_api"]["total_cost"], 0.02)
        self.assertEqual(cons_report["combined"]["ceta_api"]["avg_cost"], 0.02)
        self.assertEqual(cons_report["combined"]["ceta_api"]["settled_cost_queries"], 1)
        self.assertEqual(cons_report["combined"]["ceta_api"]["unsettled_cost_queries"], 2)
        self.assertIsNone(cons_report["original"]["ceta_api_wide"]["avg_cost"])
        self.assertIn("Unsettled costs: 2/3", cons_res.stdout)
        self.assertIn("| Wide Scan (Q43-Q57) | 1 / 1 | 800 ms | 700 ms | 500 ms | 60 ms + 100 ms | pending |", cons_res.stdout)

    def test_throttled_ceta_runs_excluded_from_latency_medians(self):
        core_csv = self.repo / "results" / "ceta_api_benchmark_20261230_161206.csv"
        wide_csv = self.repo / "results" / "wide_scan_ceta_api_20261230_163653.csv"
        header = (
            "platform,query_id,query_category,run_number,is_cold_start,latency_ms,"
            "complete_latency_ms,download_ms,execution_time_ms,queue_time_ms,"
            "server_total_ms,poll_count,rate_limit_retries,rate_limit_wait_ms,"
            "bytes_scanned,bytes_billed,result_bytes,rows_returned,"
            "calculated_cost,cost_status,result_format,error,timestamp\n"
        )
        core_csv.write_text(
            header
            + "ceta_api,Q01,scan,1,False,500.0,350.0,150.0,200.0,50.0,250.0,1,0,0.0,0,0,100,10,0.01,settled,parquet,,2026-12-30T16:12:00Z\n"
            + "ceta_api,Q01,scan,2,False,12500.0,12350.0,150.0,200.0,50.0,250.0,2,1,12000.0,0,0,100,10,0.05,settled,parquet,,2026-12-30T16:12:15Z\n"
            + "ceta_api,Q02,scan,1,False,15500.0,15350.0,150.0,200.0,50.0,250.0,2,1,15000.0,0,0,100,10,,pending,parquet,,2026-12-30T16:12:35Z\n"
        )
        wide_csv.write_text(
            header
            + "ceta_api,Q43,wide_scan,1,False,500.0,350.0,150.0,200.0,50.0,250.0,1,0,0.0,0,0,100,10,0.06,settled,parquet,,2026-12-30T16:36:00Z\n"
        )

        core_res = self.run_script("analyze_all_results.py")
        self.assertEqual(core_res.returncode, 0, core_res.stderr)
        core_report = self.report("analysis_summary.json")
        # Throttled runs are excluded from latency stats, but still count toward settled and unsettled costs.
        self.assertEqual(core_report["platforms"]["ceta_api"]["total_queries"], 3)
        self.assertEqual(core_report["platforms"]["ceta_api"]["warm_stats"]["median"], 500.0)
        self.assertEqual(core_report["platforms"]["ceta_api"]["throttled_runs"], 2)
        self.assertEqual(core_report["costs"]["ceta_api"]["total_cost"], 0.06)
        self.assertEqual(core_report["costs"]["ceta_api"]["avg_cost_per_query"], 0.03)
        self.assertEqual(core_report["costs"]["ceta_api"]["settled_cost_queries"], 2)
        self.assertEqual(core_report["costs"]["ceta_api"]["unsettled_cost_queries"], 1)
        self.assertEqual(core_report["costs"]["ceta_api"]["query_costs"], {"Q01": 0.03})
        self.assertEqual(core_report["hosted_timing_breakdown"]["core"]["settled_cost_queries"], 2)
        self.assertEqual(core_report["hosted_timing_breakdown"]["core"]["unsettled_cost_queries"], 1)
        self.assertEqual(core_report["hosted_timing_breakdown"]["core"]["avg_settled_cost"], 0.03)
        self.assertIn(
            "| Ceta Research API | $0.0300 | N/A | Hosted compute (settled API cost) |",
            core_report["tables"]["cost_comparison"],
        )
        self.assertIn(
            "| Core (Q01-Q42) | 3 / 3 | 500 ms | 350 ms | 200 ms | 50 ms + 150 ms | $0.0300 |",
            core_report["tables"]["hosted_timing_breakdown"],
        )
        self.assertIn("1/3 successful runs pending cost settlement", core_res.stdout)
        self.assertIn("excluded 2 post-submission HTTP 429 throttled run(s)", core_res.stdout)

        cons_res = self.run_script("consolidate_results.py")
        self.assertEqual(cons_res.returncode, 0, cons_res.stderr)
        cons_report = self.report("consolidated_summary.json")
        # Core stats in consolidated report match analyze_all_results.py.
        self.assertEqual(cons_report["original"]["ceta_api_original"]["total_cost"], 0.06)
        self.assertEqual(cons_report["original"]["ceta_api_original"]["avg_cost"], 0.03)
        self.assertEqual(cons_report["original"]["ceta_api_original"]["settled_cost_queries"], 2)
        self.assertEqual(cons_report["original"]["ceta_api_original"]["unsettled_cost_queries"], 1)
        self.assertEqual(cons_report["combined"]["ceta_api"]["total_queries"], 4)
        self.assertEqual(cons_report["combined"]["ceta_api"]["warm_median"], 500.0)
        self.assertEqual(cons_report["combined"]["ceta_api"]["throttled_runs"], 2)
        self.assertEqual(cons_report["combined"]["ceta_api"]["total_cost"], 0.12)
        self.assertEqual(cons_report["combined"]["ceta_api"]["avg_cost"], 0.04)
        self.assertEqual(cons_report["combined"]["ceta_api"]["settled_cost_queries"], 3)
        self.assertEqual(cons_report["combined"]["ceta_api"]["unsettled_cost_queries"], 1)
        self.assertIn(
            "| Core (Q01-Q42) | 3 / 3 | 500 ms | 350 ms | 200 ms | 50 ms + 150 ms | $0.0300 |",
            cons_report["tables"]["hosted_timing_breakdown"],
        )
        self.assertIn(
            "| Combined (Q01-Q57) | 4 / 4 | 500 ms | 350 ms | 200 ms | 50 ms + 150 ms | $0.0400 |",
            cons_report["tables"]["hosted_timing_breakdown"],
        )
        self.assertIn("| Ceta Research API | $0.0400 | 500 ms | - |", cons_res.stdout)
        self.assertIn("Unsettled costs: 1/4", cons_res.stdout)
        self.assertIn("Throttled runs: 2", cons_res.stdout)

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
