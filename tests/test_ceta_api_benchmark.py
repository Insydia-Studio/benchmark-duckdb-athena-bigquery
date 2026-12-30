"""Offline unit tests for the Ceta Research hosted API benchmark runner."""

import csv
import importlib
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch
import urllib.error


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
        with self.assertRaises(self.ceta.CetaAPIError):
            self.ceta.validate_payload(b'[{"a": 1}]', "json", expected_rows=2)

        self.assertEqual(self.ceta.validate_payload(b"a,b\n1,2\n", "csv"), 1)
        self.assertEqual(self.ceta.validate_payload(b"a,b\n", "csv"), 0)

    def test_validate_csv_rejects_empty_html_malformed_and_row_mismatch(self):
        bad_payloads = [
            b"",
            b"   \r\n",
            b"<!DOCTYPE html><html><body>502 Bad Gateway</body></html>",
            b"<html><body>Error</body></html>",
            b'a,b\n"unterminated,2\n',
            b"a,b\n1,2,3\n",
            b"a,\n1,2\n",
        ]
        for payload in bad_payloads:
            with self.subTest(payload=payload):
                with self.assertRaises(self.ceta.CetaAPIError):
                    self.ceta.validate_payload(payload, "csv")

        with self.assertRaises(self.ceta.CetaAPIError):
            self.ceta.validate_payload(b"a,b\n1,2\n", "csv", expected_rows=3)

        # End-to-end run_query rejects empty, HTML, malformed, and short CSVs for rowCount=3.
        for label, payload in [
            ("zero-byte", b""),
            ("html-error", b"<!DOCTYPE html><html><body>502</body></html>"),
            ("unterminated-quote", b'a,b\n"1,2\n'),
            ("row-mismatch", b"a,b\n1,2\n"),
        ]:
            with self.subTest(case=label):
                fc = FakeClock()

                def fake_http(method, url, headers, body, timeout, body_bytes=payload):
                    if url.endswith("/data-explorer/execute"):
                        return 202, {}, json.dumps({"taskId": "task-csv"}).encode()
                    if url.endswith("/data-explorer/tasks/task-csv"):
                        return 200, {}, json.dumps({
                            "status": "completed",
                            "artifactId": "art-csv",
                            "executionTime": 0.1,
                            "rowCount": 3,
                        }).encode()
                    if "/artifacts/art-csv/download/result.csv" in url:
                        return 200, {}, json.dumps({
                            "available": True,
                            "url": "https://storage.example/r.csv",
                        }).encode()
                    if url == "https://storage.example/r.csv":
                        return 200, {}, body_bytes
                    raise AssertionError(url)

                runner = self.ceta.CetaAPIRunner(
                    api_key="test-key",
                    result_format="csv",
                    poll_interval=0.1,
                    http_request=fake_http,
                    sleep_fn=fc.sleep,
                    clock_fn=fc.clock,
                )
                res, _ = runner.run_query("Q01", "scan", "SELECT 1", 1, False)
                self.assertNotEqual(res.error, "")

        # Valid 3-row CSV succeeds when rowCount=3.
        fc = FakeClock()
        valid_csv = b"a,b\n1,2\n3,4\n5,6\n"

        def ok_http(method, url, headers, body, timeout):
            if url.endswith("/data-explorer/execute"):
                return 202, {}, json.dumps({"taskId": "task-csv-ok"}).encode()
            if url.endswith("/data-explorer/tasks/task-csv-ok"):
                return 200, {}, json.dumps({
                    "status": "completed",
                    "artifactId": "art-csv-ok",
                    "executionTime": 0.1,
                    "rowCount": 3,
                }).encode()
            if "/artifacts/art-csv-ok/download/result.csv" in url:
                return 200, {}, json.dumps({
                    "available": True,
                    "url": "https://storage.example/ok.csv",
                }).encode()
            if url == "https://storage.example/ok.csv":
                return 200, {}, valid_csv
            raise AssertionError(url)

        runner = self.ceta.CetaAPIRunner(
            api_key="test-key",
            result_format="csv",
            poll_interval=0.1,
            http_request=ok_http,
            sleep_fn=fc.sleep,
            clock_fn=fc.clock,
        )
        res, _ = runner.run_query("Q01", "scan", "SELECT 1", 1, False)
        self.assertEqual(res.error, "")
        self.assertEqual(res.rows_returned, 3)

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
        self.assertEqual(res.rate_limit_retries, 0)
        self.assertEqual(res.rate_limit_wait_ms, 0.0)
        self.assertEqual(res.error, "")

    def test_polling_429_tracks_backoff_and_excludes_from_summary(self):
        fc = FakeClock(start=10.0)
        poll_calls = 0

        def fake_http(method, url, headers, body, timeout):
            nonlocal poll_calls
            if url.endswith("/data-explorer/execute"):
                fc.now += 0.05
                return 202, {}, json.dumps({"taskId": "task-p429"}).encode()
            if url.endswith("/data-explorer/tasks/task-p429"):
                poll_calls += 1
                fc.now += 0.05
                if poll_calls == 1:
                    return 429, {"Retry-After": "12"}, b'{"detail":"rate limited"}'
                return 200, {}, json.dumps({
                    "status": "completed",
                    "artifactId": "art-p429",
                    "executionTime": 0.15,
                    "rowCount": 5,
                    "cost": 0.01,
                    "costStatus": "settled",
                }).encode()
            if "/artifacts/art-p429/download/result.parquet" in url:
                fc.now += 0.02
                return 200, {}, json.dumps({"available": True, "url": "https://storage.example/p429"}).encode()
            if url == "https://storage.example/p429":
                fc.now += 0.03
                return 200, {}, VALID_PARQUET
            raise AssertionError(url)

        runner = self.ceta.CetaAPIRunner(
            api_key="test-key",
            poll_interval=0.1,
            http_request=fake_http,
            sleep_fn=fc.sleep,
            clock_fn=fc.clock,
        )
        throttled_res, _ = runner.run_query("Q01", "scan", "SELECT 1", 1, False)

        self.assertEqual(throttled_res.error, "")
        self.assertEqual(throttled_res.rate_limit_retries, 1)
        self.assertAlmostEqual(throttled_res.rate_limit_wait_ms, 12000.0, places=2)
        self.assertGreater(throttled_res.latency_ms, 12000.0)

        clean_res = self.ceta.CetaBenchmarkResult(
            platform="ceta_api",
            query_id="Q01",
            query_category="scan",
            run_number=2,
            is_cold_start=False,
            latency_ms=500.0,
            execution_time_ms=150.0,
            calculated_cost=0.01,
            cost_status="settled",
        )
        buf = io.StringIO()
        with patch("sys.stdout", buf):
            self.ceta.print_suite_summary("core", [clean_res, throttled_res])
        summary_out = buf.getvalue()
        self.assertIn("Throttled runs: 1", summary_out)
        self.assertIn("Warm E2E latency:  median 500.0 ms", summary_out)

    def test_download_metadata_and_file_429_tracks_backoff(self):
        for stage in ("metadata", "file"):
            with self.subTest(stage=stage):
                fc = FakeClock(start=20.0)
                meta_calls = 0
                file_calls = 0

                def fake_http(method, url, headers, body, timeout, target=stage):
                    nonlocal meta_calls, file_calls
                    if url.endswith("/data-explorer/execute"):
                        fc.now += 0.05
                        return 202, {}, json.dumps({"taskId": "task-d429"}).encode()
                    if url.endswith("/data-explorer/tasks/task-d429"):
                        fc.now += 0.05
                        return 200, {}, json.dumps({
                            "status": "completed",
                            "artifactId": "art-d429",
                            "executionTime": 0.15,
                            "rowCount": 4,
                            "cost": 0.01,
                            "costStatus": "settled",
                        }).encode()
                    if "/artifacts/art-d429/download/result.parquet" in url:
                        meta_calls += 1
                        fc.now += 0.02
                        if target == "metadata" and meta_calls == 1:
                            return 429, {"Retry-After": "12"}, b'{"detail":"rate limited"}'
                        return 200, {}, json.dumps({
                            "available": True,
                            "url": "https://storage.example/d429",
                        }).encode()
                    if url == "https://storage.example/d429":
                        file_calls += 1
                        fc.now += 0.03
                        if target == "file" and file_calls == 1:
                            return 429, {"Retry-After": "7"}, b"rate limited"
                        return 200, {}, VALID_PARQUET
                    raise AssertionError(url)

                runner = self.ceta.CetaAPIRunner(
                    api_key="test-key",
                    poll_interval=0.1,
                    http_request=fake_http,
                    sleep_fn=fc.sleep,
                    clock_fn=fc.clock,
                )
                res, _ = runner.run_query("Q01", "scan", "SELECT 1", 1, False)
                expected_wait = 12000.0 if stage == "metadata" else 7000.0
                self.assertEqual(res.error, "")
                self.assertEqual(res.rate_limit_retries, 1)
                self.assertAlmostEqual(res.rate_limit_wait_ms, expected_wait, places=2)
                self.assertLess(res.complete_latency_ms, 500.0)
                self.assertGreaterEqual(res.download_ms, expected_wait)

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

    def test_settle_pending_costs_handles_transport_errors(self):
        fc = FakeClock()

        def fake_http(method, url, headers, body, timeout):
            if url.endswith("/data-explorer/tasks/t-urlerr"):
                raise urllib.error.URLError("dns lookup failed")
            if url.endswith("/data-explorer/tasks/t-timeout"):
                raise TimeoutError("timed out")
            if url.endswith("/data-explorer/tasks/t-ok"):
                return 200, {}, json.dumps({"cost": 0.015, "costStatus": "settled"}).encode()
            raise AssertionError(url)

        runner = self.ceta.CetaAPIRunner(
            api_key="test-key",
            http_request=fake_http,
            sleep_fn=fc.sleep,
            clock_fn=fc.clock,
        )
        r1 = self.ceta.CetaBenchmarkResult("ceta_api", "Q01", "scan", 1, False, 500.0, cost_status="pending")
        r2 = self.ceta.CetaBenchmarkResult("ceta_api", "Q02", "scan", 1, False, 500.0, cost_status="pending")
        r3 = self.ceta.CetaBenchmarkResult("ceta_api", "Q03", "scan", 1, False, 500.0, cost_status="pending")

        remaining = self.ceta.settle_pending_costs(
            runner,
            [(r1, "t-urlerr"), (r2, "t-timeout"), (r3, "t-ok")],
            sleep_fn=fc.sleep,
            pause_seconds=0.0,
        )
        self.assertEqual([tid for _, tid in remaining], ["t-urlerr", "t-timeout"])
        self.assertEqual(r1.cost_status, "pending")
        self.assertIsNone(r1.calculated_cost)
        self.assertEqual(r2.cost_status, "pending")
        self.assertIsNone(r2.calculated_cost)
        self.assertEqual(r3.cost_status, "settled")
        self.assertAlmostEqual(r3.calculated_cost, 0.015, places=6)

    def test_run_suite_checkpoints_before_settlement_and_survives_settlement_errors(self):
        fc = FakeClock()
        q1_settle_calls = 0
        checkpoint_rows_before_settle = []

        with tempfile.TemporaryDirectory() as td:
            out_dir = Path(td)
            queries = self.ceta.get_suite_queries("core", ["Q01", "Q02"])

            def fake_http(method, url, headers, body, timeout):
                nonlocal q1_settle_calls
                if url.endswith("/data-explorer/execute"):
                    sql = json.loads(body.decode())["query"]
                    tid = "task-q01" if "AAPL" in sql else "task-q02"
                    return 202, {}, json.dumps({"taskId": tid}).encode()
                if url.endswith("/data-explorer/tasks/task-q01"):
                    q1_settle_calls += 1
                    if q1_settle_calls == 1:
                        return 200, {}, json.dumps({
                            "status": "completed",
                            "artifactId": "art-q01",
                            "executionTime": 0.1,
                            "rowCount": 10,
                            "cost": None,
                            "costStatus": "pending",
                        }).encode()
                    if q1_settle_calls <= 4:
                        csvs = list(out_dir.glob("ceta_api_benchmark_*.csv"))
                        if csvs:
                            with open(csvs[0]) as h:
                                checkpoint_rows_before_settle.append(len(list(csv.DictReader(h))))
                        raise urllib.error.URLError("transient network drop")
                    return 200, {}, json.dumps({"cost": 0.0123, "costStatus": "settled"}).encode()
                if url.endswith("/data-explorer/tasks/task-q02"):
                    if not any(r == "q02-done" for r in checkpoint_rows_before_settle):
                        checkpoint_rows_before_settle.append("q02-done")
                        return 200, {}, json.dumps({
                            "status": "completed",
                            "artifactId": "art-q02",
                            "executionTime": 0.1,
                            "rowCount": 12,
                            "cost": None,
                            "costStatus": "pending",
                        }).encode()
                    raise TimeoutError("settlement timeout")
                if "/artifacts/" in url and "/download/result.parquet" in url:
                    return 200, {}, json.dumps({"available": True, "url": "https://storage.example/s.parquet"}).encode()
                if url == "https://storage.example/s.parquet":
                    return 200, {}, VALID_PARQUET
                raise AssertionError(url)

            runner = self.ceta.CetaAPIRunner(
                api_key="test-key",
                poll_interval=0.1,
                http_request=fake_http,
                sleep_fn=fc.sleep,
                clock_fn=fc.clock,
            )
            with patch("sys.stdout", io.StringIO()):
                results, csv_path = self.ceta.run_suite(
                    runner=runner,
                    suite="core",
                    queries=queries,
                    runs=1,
                    track_cold_start=False,
                    pause_seconds=0.0,
                    output_dir=out_dir,
                )

            # CSV was already checkpointed with Q01 before the first settlement attempt ran.
            self.assertIn(1, checkpoint_rows_before_settle)
            self.assertEqual([r.query_id for r in results], ["Q01", "Q02"])
            self.assertEqual(results[0].error, "")
            self.assertEqual(results[1].error, "")
            self.assertEqual(results[0].cost_status, "settled")
            self.assertAlmostEqual(results[0].calculated_cost, 0.0123, places=6)
            self.assertEqual(results[1].cost_status, "pending")
            self.assertIsNone(results[1].calculated_cost)

            with open(csv_path) as handle:
                saved = list(csv.DictReader(handle))
            self.assertEqual([row["query_id"] for row in saved], ["Q01", "Q02"])
            self.assertEqual(saved[0]["cost_status"], "settled")
            self.assertEqual(saved[1]["cost_status"], "pending")
            self.assertEqual(saved[1]["calculated_cost"], "")

    def test_suite_queries_and_schema_overrides(self):
        queries_platform = importlib.import_module("queries_platform")
        queries_wide_scan = importlib.import_module("queries_wide_scan")

        core = self.ceta.get_suite_queries("core")
        wide = self.ceta.get_suite_queries("wide_scan")
        self.assertEqual(len(core), 42)
        self.assertEqual(len(wide), 15)

        self.assertEqual(
            set(queries_platform.CETA_API_OVERRIDES.keys()),
            {"Q04", "Q22", "Q23", "Q24", "Q25", "Q26", "Q31", "Q33", "Q34", "Q35"},
        )

        core_by_id = {q.id: q for q in core}
        for qid in ("Q04", "Q22", "Q24", "Q25", "Q26"):
            self.assertEqual(
                core_by_id[qid],
                queries_platform.BIGQUERY_OVERRIDES[qid],
                f"{qid} must map to BIGQUERY_OVERRIDES[{qid}]",
            )
        for qid in ("Q23", "Q34", "Q35"):
            self.assertEqual(
                core_by_id[qid],
                queries_platform.ATHENA_OVERRIDES[qid],
                f"{qid} must map to ATHENA_OVERRIDES[{qid}]",
            )

        q31_sql = core_by_id["Q31"].sql_template
        for expr in (
            "r.priceToEarningsRatio",
            "r.enterpriseValueMultiple",
            "r.netProfitMargin",
            "r.debtToEquityRatio",
            "NULLIF(r.priceToEarningsRatio, 0)",
        ):
            self.assertIn(expr, q31_sql)
        self.assertNotIn("SAFE_DIVIDE", q31_sql)

        q33_sql = core_by_id["Q33"].sql_template
        for expr in (
            "r.netProfitMargin",
            "r.assetTurnover",
            "r.debtToEquityRatio",
            "NULLIF(1 + COALESCE(r.debtToEquityRatio, 0), 0)",
        ):
            self.assertIn(expr, q33_sql)
        self.assertNotIn("SAFE_DIVIDE", q33_sql)

        core_sql = "\n".join(q.sql_template for q in core)
        for obsolete in ("roeTTM", "peRatio", "estimatedEpsAvg", "peersList", "sp.dateAdded"):
            self.assertNotIn(obsolete, core_sql)

        wide_by_id = {q.id: q for q in wide}
        for qid in ("Q43", "Q44", "Q51", "Q52", "Q54", "Q55", "Q57"):
            self.assertEqual(
                wide_by_id[qid],
                queries_wide_scan.DUCKDB_OVERRIDES[qid],
                f"{qid} must map to wide-scan DUCKDB_OVERRIDES[{qid}]",
            )
        self.assertIn("p.averageVolume", wide_by_id["Q54"].sql_template)
        self.assertIn("NULLIF(p.averageVolume, 0)", wide_by_id["Q54"].sql_template)
        self.assertIn("p.averageVolume", wide_by_id["Q57"].sql_template)
        self.assertIn("month_epoch", wide_by_id["Q51"].sql_template)
        self.assertIn("week_epoch", wide_by_id["Q52"].sql_template)
        for qid in ("Q43", "Q44", "Q55"):
            self.assertIn("adjClose", wide_by_id[qid].sql_template)

        wide_sql = "\n".join(q.sql_template for q in wide)
        for obsolete in ("changePercent", "volAvg"):
            self.assertNotIn(obsolete, wide_sql)

        filtered = self.ceta.get_suite_queries("core", ["Q01", "Q33"])
        self.assertEqual([q.id for q in filtered], ["Q01", "Q33"])
        with self.assertRaises(ValueError):
            self.ceta.get_suite_queries("core", [])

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

    def test_cli_rejects_empty_and_unknown_query_filters(self):
        script = SCRIPTS / "run_ceta_api_benchmark.py"
        env = {k: v for k, v in os.environ.items() if k != "CR_API_KEY"}

        bad_argvs = [
            (["--suite", "all", "--queries", ""], "--queries"),
            (["--suite", "all", "--queries", " , "], "--queries"),
            (["--suite", "all", "--queries", "", "--dry-run"], "--queries"),
            (["--suite", "core", "--queries", "Q43"], "Q43"),
            (["--suite", "all", "--queries", "Q01,Q999"], "Q999"),
        ]
        for argv, expected_err in bad_argvs:
            with self.subTest(argv=argv):
                res = subprocess.run(
                    [sys.executable, "-E", "-S", "-B", str(script), "--base-url", "http://127.0.0.1:1", *argv],
                    env=env, text=True, capture_output=True, timeout=15,
                )
                self.assertEqual(res.returncode, 2, res.stderr)
                self.assertIn(expected_err, res.stderr)
                self.assertNotIn("CR_API_KEY", res.stderr)
                self.assertEqual(res.stdout, "")

        # In-process verification: run_suite is never invoked for empty/unknown filters.
        with patch.dict(os.environ, {"CR_API_KEY": "fake-key"}), patch.object(
            self.ceta, "run_suite"
        ) as mock_run_suite, patch("sys.stderr", io.StringIO()):
            for argv in (
                ["--suite", "all", "--queries", ""],
                ["--suite", "all", "--queries", " , "],
                ["--suite", "core", "--queries", "Q43"],
                ["--suite", "all", "--queries", "Q01,Q999"],
            ):
                with self.assertRaises(SystemExit) as ctx:
                    self.ceta.main(argv)
                self.assertEqual(ctx.exception.code, 2)
            mock_run_suite.assert_not_called()

        # Valid --suite all --queries Q01 only selects Q01 in core.
        dry_q01 = subprocess.run(
            [sys.executable, "-E", "-S", "-B", str(script), "--suite", "all", "--queries", "Q01", "--dry-run"],
            env=env, text=True, capture_output=True, timeout=15,
        )
        self.assertEqual(dry_q01.returncode, 0, dry_q01.stderr)
        self.assertIn("Suite: core (1 queries)", dry_q01.stdout)
        self.assertNotIn("Suite: wide_scan", dry_q01.stdout)


if __name__ == "__main__":
    unittest.main()
