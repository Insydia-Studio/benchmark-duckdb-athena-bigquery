"""Offline unit tests for the Ceta Research hosted API benchmark runner."""

import csv
import importlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[1]
SCRIPTS = ROOT / "scripts"
SCRIPT_MODULES = (
    "queries",
    "queries_platform",
    "queries_wide_scan",
    "result_files",
    "run_ceta_api_benchmark",
)
VALID_PARQUET = b"PAR1" + b"\x00" * 16 + b"PAR1"


class FakeClock:
    def __init__(self, start: float = 100.0):
        self.now = start
        self.sleeps: list[float] = []

    def clock(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds


class CetaAPIBenchmarkTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls._orig_path = list(sys.path)
        cls._orig_modules = {
            name: sys.modules.get(name) for name in SCRIPT_MODULES
        }
        sys.path.insert(0, str(SCRIPTS))
        cls.ceta = importlib.import_module("run_ceta_api_benchmark")

    @classmethod
    def tearDownClass(cls):
        sys.path[:] = cls._orig_path
        for name, mod in cls._orig_modules.items():
            if mod is None:
                sys.modules.pop(name, None)
            else:
                sys.modules[name] = mod

    def setUp(self):
        self.ceta = self.__class__.ceta

    def test_parse_iso_timestamp_handles_nanoseconds_and_short_fractions(self):
        nano = self.ceta.parse_iso_timestamp("2026-12-30T16:00:13.028522543Z")
        short = self.ceta.parse_iso_timestamp("2026-12-30T16:00:13.2123Z")
        self.assertIsNotNone(nano)
        self.assertIsNotNone(short)
        self.assertEqual(nano.microsecond, 28522)
        self.assertEqual(short.microsecond, 212300)
        self.assertIsNone(self.ceta.parse_iso_timestamp(""))

    def test_compute_server_timings(self):
        task = {
            "executionTime": 0.137254,
            "submittedAt": "2026-12-30T16:00:29.359782Z",
            "startedAt": "2026-12-30T16:00:29.425956Z",
            "completedAt": "2026-12-30T16:00:29.563210Z",
        }
        exec_ms, queue_ms, total_ms = self.ceta.compute_server_timings(task)
        self.assertAlmostEqual(exec_ms, 137.254, places=3)
        self.assertAlmostEqual(queue_ms, 66.174, places=3)
        self.assertAlmostEqual(total_ms, 203.428, places=3)

    def test_validate_payload(self):
        self.assertIsNone(self.ceta.validate_payload(VALID_PARQUET, "parquet"))
        with self.assertRaises(self.ceta.CetaAPIError):
            self.ceta.validate_payload(b"NOT_PARQUET_PAYLOAD", "parquet")
        with self.assertRaises(self.ceta.CetaAPIError):
            self.ceta.validate_payload(b"PAR1PAR1", "parquet")

        self.assertEqual(self.ceta.validate_payload(b'[{"a": 1}, {"a": 2}]', "json"), 2)
        with self.assertRaises(self.ceta.CetaAPIError):
            self.ceta.validate_payload(b'{"not": "a list"}', "json")

        self.assertIsNone(self.ceta.validate_payload(b"a,b\n1,2\n", "csv"))

    def test_run_query_end_to_end_parquet(self):
        fc = FakeClock(start=10.0)
        calls = []

        def fake_http(method, url, headers, body, timeout):
            calls.append((method, url, json.loads(body.decode()) if body else None))
            if url.endswith("/data-explorer/execute"):
                fc.now += 0.08
                return 202, {}, json.dumps({"taskId": "task-1", "status": "queued"}).encode()
            if url.endswith("/data-explorer/tasks/task-1"):
                fc.now += 0.05
                if len([c for c in calls if "tasks/task-1" in c[1]]) == 1:
                    return 200, {}, json.dumps({"status": "running"}).encode()
                return 200, {}, json.dumps({
                    "status": "completed",
                    "artifactId": "art-1",
                    "executionTime": 0.25,
                    "submittedAt": "2026-12-30T16:00:00.000000Z",
                    "startedAt": "2026-12-30T16:00:00.050000Z",
                    "completedAt": "2026-12-30T16:00:00.300000Z",
                    "rowCount": 1521,
                    "cost": 0.002349,
                    "costStatus": "settled",
                }).encode()
            if "/artifacts/art-1/download/result.parquet" in url:
                fc.now += 0.04
                return 200, {}, json.dumps({
                    "available": True,
                    "url": "https://storage.example/result.parquet",
                }).encode()
            if url == "https://storage.example/result.parquet":
                fc.now += 0.11
                return 200, {}, VALID_PARQUET
            raise AssertionError(f"Unexpected URL: {url}")

        runner = self.ceta.CetaAPIRunner(
            api_key="test-key",
            http_request=fake_http,
            sleep_fn=fc.sleep,
            clock_fn=fc.clock,
        )
        res, task_id = runner.run_query("Q01", "scan", "SELECT 1", 1, False)

        self.assertEqual(task_id, "task-1")
        self.assertEqual(res.error, "")
        self.assertEqual(res.platform, "ceta_api")
        self.assertEqual(res.rows_returned, 1521)
        self.assertEqual(res.result_bytes, len(VALID_PARQUET))
        self.assertEqual(res.poll_count, 2)
        self.assertAlmostEqual(res.execution_time_ms, 250.0, places=2)
        self.assertAlmostEqual(res.queue_time_ms, 50.0, places=2)
        self.assertAlmostEqual(res.server_total_ms, 300.0, places=2)
        self.assertAlmostEqual(res.download_ms, 150.0, places=2)
        # 0.08 submit + 0.15 sleep + 0.05 poll1 + 0.20 sleep + 0.05 poll2 = 0.53s
        self.assertAlmostEqual(res.complete_latency_ms, 530.0, places=2)
        self.assertAlmostEqual(res.latency_ms, 680.0, places=2)
        self.assertAlmostEqual(res.calculated_cost, 0.002349, places=6)
        self.assertEqual(res.cost_status, "settled")
        self.assertNotIn("limit", calls[0][2]["options"])
        self.assertNotIn("resources", calls[0][2])

    def test_optional_resources_and_limit_sent_in_submit_payload(self):
        fc = FakeClock()
        payloads = []

        def fake_http(method, url, headers, body, timeout):
            if url.endswith("/data-explorer/execute"):
                payloads.append(json.loads(body.decode()))
                return 202, {}, json.dumps({"taskId": "task-r"}).encode()
            if url.endswith("/data-explorer/tasks/task-r"):
                return 200, {}, json.dumps({
                    "status": "completed",
                    "artifactId": "art-r",
                    "executionTime": 0.1,
                    "rowCount": 1,
                }).encode()
            if "/artifacts/art-r/download/result.parquet" in url:
                return 200, {}, json.dumps({"available": True, "url": "https://storage.example/r"}).encode()
            if url == "https://storage.example/r":
                return 200, {}, VALID_PARQUET
            raise AssertionError(url)

        runner = self.ceta.CetaAPIRunner(
            api_key="test-key",
            limit=5000,
            memory_mb=8192,
            threads=4,
            poll_interval=0.1,
            http_request=fake_http,
            sleep_fn=fc.sleep,
            clock_fn=fc.clock,
        )
        res, _ = runner.run_query("Q35", "timeseries", "SELECT 1", 0, True)
        self.assertEqual(res.error, "")
        self.assertEqual(payloads[0]["options"]["limit"], 5000)
        self.assertEqual(payloads[0]["resources"], {"memoryMb": 8192, "threads": 4})

    def test_submit_retries_429_without_polluting_timer(self):
        fc = FakeClock(start=50.0)
        submit_attempts = 0

        def fake_http(method, url, headers, body, timeout):
            nonlocal submit_attempts
            if url.endswith("/data-explorer/execute"):
                submit_attempts += 1
                if submit_attempts == 1:
                    fc.now += 0.05
                    return 429, {"Retry-After": "12"}, b'{"detail":"rate limited"}'
                fc.now += 0.05
                return 202, {}, json.dumps({"taskId": "task-2"}).encode()
            if url.endswith("/data-explorer/tasks/task-2"):
                fc.now += 0.05
                return 200, {}, json.dumps({
                    "status": "completed",
                    "artifactId": "art-2",
                    "executionTime": 0.1,
                    "rowCount": 5,
                }).encode()
            if "/artifacts/art-2/download/result.parquet" in url:
                fc.now += 0.02
                return 200, {}, json.dumps({"available": True, "url": "https://storage.example/p2"}).encode()
            if url == "https://storage.example/p2":
                fc.now += 0.03
                return 200, {}, VALID_PARQUET
            raise AssertionError(url)

        runner = self.ceta.CetaAPIRunner(
            api_key="test-key",
            poll_interval=0.2,
            http_request=fake_http,
            sleep_fn=fc.sleep,
            clock_fn=fc.clock,
        )
        res, _ = runner.run_query("Q07", "aggregation", "SELECT 1", 0, True)

        self.assertEqual(submit_attempts, 2)
        self.assertEqual(fc.sleeps, [12.0, 0.2])
        # Timer restarted on attempt 2: 0.05 submit + 0.20 poll + 0.05 get + 0.05 dl = 0.35s
        self.assertAlmostEqual(res.latency_ms, 350.0, places=2)
        self.assertEqual(res.error, "")

    def test_download_retries_preparing_artifact_and_counts_json_rows(self):
        fc = FakeClock(start=0.0)
        dl_calls = 0

        def fake_http(method, url, headers, body, timeout):
            nonlocal dl_calls
            if url.endswith("/data-explorer/execute"):
                return 202, {}, json.dumps({"taskId": "task-j"}).encode()
            if url.endswith("/data-explorer/tasks/task-j"):
                return 200, {}, json.dumps({
                    "status": "completed",
                    "artifactId": "art-j",
                    "executionTime": 0.05,
                    "rowCount": 0,
                }).encode()
            if "/artifacts/art-j/download/result.json" in url:
                dl_calls += 1
                if dl_calls == 1:
                    return 200, {}, json.dumps({"available": False, "retryAfter": 5}).encode()
                return 200, {}, json.dumps({"available": True, "url": "https://storage.example/r.json"}).encode()
            if url == "https://storage.example/r.json":
                return 200, {}, b'[{"x": 1}, {"x": 2}, {"x": 3}]'
            raise AssertionError(url)

        runner = self.ceta.CetaAPIRunner(
            api_key="test-key",
            result_format="json",
            poll_interval=0.1,
            http_request=fake_http,
            sleep_fn=fc.sleep,
            clock_fn=fc.clock,
        )
        res, _ = runner.run_query("Q09", "aggregation", "SELECT 1", 1, False)

        self.assertEqual(res.error, "")
        self.assertEqual(res.rows_returned, 3)
        self.assertEqual(dl_calls, 2)
        # Retry-After=5 is capped at 1.0s during conversion polling
        self.assertEqual(fc.sleeps, [0.1, 1.0])

    def test_failed_query_records_error_without_downloading(self):
        fc = FakeClock()

        def fake_http(method, url, headers, body, timeout):
            if url.endswith("/data-explorer/execute"):
                return 202, {}, json.dumps({"taskId": "task-fail"}).encode()
            if url.endswith("/data-explorer/tasks/task-fail"):
                return 200, {}, json.dumps({"status": "failed", "error": "Column not found"}).encode()
            raise AssertionError(f"Should not download failed task: {url}")

        runner = self.ceta.CetaAPIRunner(
            api_key="test-key",
            poll_interval=0.1,
            http_request=fake_http,
            sleep_fn=fc.sleep,
            clock_fn=fc.clock,
        )
        res, _ = runner.run_query("Q22", "join", "SELECT bad", 0, True)

        self.assertEqual(res.error, "Column not found")
        self.assertEqual(res.rows_returned, 0)

    def test_settle_pending_costs_updates_pending_tasks(self):
        fc = FakeClock()

        def fake_http(method, url, headers, body, timeout):
            if url.endswith("/data-explorer/tasks/t-pending"):
                return 200, {}, json.dumps({"cost": 0.01125, "costStatus": "settled"}).encode()
            if url.endswith("/data-explorer/tasks/t-still"):
                return 200, {}, json.dumps({"cost": None, "costStatus": "pending"}).encode()
            raise AssertionError(f"Unexpected poll: {url}")

        runner = self.ceta.CetaAPIRunner(
            api_key="test-key",
            http_request=fake_http,
            sleep_fn=fc.sleep,
            clock_fn=fc.clock,
        )
        r_pending = self.ceta.CetaBenchmarkResult("ceta_api", "Q01", "scan", 1, False, 500.0, cost_status="pending")
        r_settled = self.ceta.CetaBenchmarkResult("ceta_api", "Q02", "scan", 1, False, 400.0, calculated_cost=0.01, cost_status="settled")
        r_still = self.ceta.CetaBenchmarkResult("ceta_api", "Q03", "scan", 1, False, 600.0, cost_status="pending")

        remaining = self.ceta.settle_pending_costs(
            runner,
            [(r_pending, "t-pending"), (r_settled, "t-settled"), (r_still, "t-still")],
            sleep_fn=fc.sleep,
            pause_seconds=0.0,
        )
        self.assertAlmostEqual(r_pending.calculated_cost, 0.01125, places=6)
        self.assertEqual(r_pending.cost_status, "settled")
        self.assertEqual(len(remaining), 1)
        self.assertEqual(remaining[0][1], "t-still")

    def test_suite_queries_and_schema_overrides(self):
        core = self.ceta.get_suite_queries("core")
        wide = self.ceta.get_suite_queries("wide_scan")
        self.assertEqual(len(core), 42)
        self.assertEqual(len(wide), 15)

        core_sql = "\n".join(q.sql_template for q in core)
        for obsolete in ("roeTTM", "peRatio", "estimatedEpsAvg", "peersList", "sp.dateAdded"):
            self.assertNotIn(obsolete, core_sql)

        wide_sql = "\n".join(q.sql_template for q in wide)
        for obsolete in ("changePercent", "volAvg"):
            self.assertNotIn(obsolete, wide_sql)

        filtered = self.ceta.get_suite_queries("core", ["Q01", "Q33"])
        self.assertEqual([q.id for q in filtered], ["Q01", "Q33"])

    def test_write_results_csv_schema(self):
        with tempfile.TemporaryDirectory() as td:
            path = Path(td) / "out.csv"
            row = self.ceta.CetaBenchmarkResult(
                platform="ceta_api",
                query_id="Q01",
                query_category="scan",
                run_number=1,
                is_cold_start=False,
                latency_ms=712.5,
                complete_latency_ms=470.0,
                download_ms=242.5,
                execution_time_ms=137.3,
                queue_time_ms=66.2,
                server_total_ms=203.5,
                poll_count=2,
                result_bytes=67057,
                rows_returned=1757,
                calculated_cost=0.002349,
                cost_status="settled",
            )
            self.ceta.write_results_csv([row], path)
            with open(path) as handle:
                rows = list(csv.DictReader(handle))
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0]["platform"], "ceta_api")
            self.assertEqual(rows[0]["rows_returned"], "1757")
            self.assertEqual(rows[0]["execution_time_ms"], "137.3")
            self.assertEqual(rows[0]["calculated_cost"], "0.002349")

    def test_cli_help_dry_run_and_missing_api_key(self):
        env = {k: v for k, v in os.environ.items() if k != "CR_API_KEY"}
        script = SCRIPTS / "run_ceta_api_benchmark.py"

        help_res = subprocess.run(
            [sys.executable, "-E", "-S", "-B", str(script), "--help"],
            env=env, text=True, capture_output=True, timeout=15,
        )
        self.assertEqual(help_res.returncode, 0, help_res.stderr)
        self.assertIn("usage:", help_res.stdout)

        dry_res = subprocess.run(
            [sys.executable, "-E", "-S", "-B", str(script), "--suite", "all", "--dry-run"],
            env=env, text=True, capture_output=True, timeout=15,
        )
        self.assertEqual(dry_res.returncode, 0, dry_res.stderr)
        self.assertIn("Suite: core (42 queries)", dry_res.stdout)
        self.assertIn("Suite: wide_scan (15 queries)", dry_res.stdout)

        no_key = subprocess.run(
            [sys.executable, "-E", "-S", "-B", str(script), "--queries", "Q01"],
            env=env, text=True, capture_output=True, timeout=15,
        )
        self.assertEqual(no_key.returncode, 2, no_key.stderr)
        self.assertIn("CR_API_KEY", no_key.stderr)
        self.assertEqual(no_key.stdout, "")


if __name__ == "__main__":
    unittest.main()
