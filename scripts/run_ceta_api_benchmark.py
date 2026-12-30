#!/usr/bin/env python3
"""
Ceta Research Hosted API Benchmark Runner (Q01-Q57).

Times the benchmark queries end to end through the Ceta Research SQL API:
  1. POST /data-explorer/execute
  2. Poll GET /data-explorer/tasks/{taskId} until terminal status
  3. Download the complete result artifact (native Parquet by default)

Captures both wall-clock end-to-end HTTP round-trip latency and server-reported
execution/queue timestamps plus settled query cost. Uses only the Python
standard library so it runs without extra packages.

Usage:
    export CR_API_KEY=your_api_key
    python3 scripts/run_ceta_api_benchmark.py --suite core
    python3 scripts/run_ceta_api_benchmark.py --suite wide_scan
    python3 scripts/run_ceta_api_benchmark.py --suite all --runs 3
    python3 scripts/run_ceta_api_benchmark.py --dry-run
"""

from __future__ import annotations

import argparse
import csv
import http.client
import io
import json
import os
import statistics
import time
import urllib.error
import urllib.request
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable, Optional

from queries_platform import get_queries_for_platform
from queries_wide_scan import get_queries as get_wide_scan_queries
from result_files import RESULTS_DIR

DEFAULT_BASE_URL = "https://api.cetaresearch.com/api/v1"
DEFAULT_FORMAT = "parquet"
DEFAULT_TIMEOUT = 180
DEFAULT_PAUSE_SECONDS = 2.0
ADAPTIVE_POLL_DELAYS = (0.15, 0.2, 0.3, 0.5, 1.0)
TERMINAL_STATUSES = frozenset({
    "completed",
    "failed",
    "execution_timed_out",
    "wait_timed_out",
    "cancelled",
})
USER_AGENT = "benchmark-duckdb-athena-bigquery/1.0"

CSV_FIELDNAMES = [
    "platform",
    "query_id",
    "query_category",
    "run_number",
    "is_cold_start",
    "latency_ms",
    "complete_latency_ms",
    "download_ms",
    "execution_time_ms",
    "queue_time_ms",
    "server_total_ms",
    "poll_count",
    "rate_limit_retries",
    "rate_limit_wait_ms",
    "bytes_scanned",
    "bytes_billed",
    "result_bytes",
    "rows_returned",
    "calculated_cost",
    "cost_status",
    "result_format",
    "error",
    "timestamp",
]


class CetaAPIError(Exception):
    """Error raised when calling the Ceta Research SQL API."""


@dataclass
class CetaBenchmarkResult:
    """Single Ceta Research hosted API benchmark run."""

    platform: str
    query_id: str
    query_category: str
    run_number: int
    is_cold_start: bool
    latency_ms: float
    complete_latency_ms: float = 0.0
    download_ms: float = 0.0
    execution_time_ms: float = 0.0
    queue_time_ms: float = 0.0
    server_total_ms: float = 0.0
    poll_count: int = 0
    rate_limit_retries: int = 0
    rate_limit_wait_ms: float = 0.0
    bytes_scanned: int = 0
    bytes_billed: int = 0
    result_bytes: int = 0
    rows_returned: int = 0
    calculated_cost: Optional[float] = None
    cost_status: str = ""
    result_format: str = DEFAULT_FORMAT
    error: str = ""
    timestamp: str = field(
        default_factory=lambda: datetime.now(timezone.utc).isoformat()
    )


def parse_iso_timestamp(value: Optional[str]) -> Optional[datetime]:
    """Parse ISO-8601 UTC timestamps, including sub-microsecond precision."""
    if not value:
        return None
    text = value.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    if "." in text:
        head, tail = text.split(".", 1)
        tz_pos = max(tail.find("+"), tail.find("-"))
        if tz_pos != -1:
            frac, tz_part = tail[:tz_pos], tail[tz_pos:]
        else:
            frac, tz_part = tail, ""
        frac = frac[:6].ljust(6, "0")
        text = f"{head}.{frac}{tz_part}"
    return datetime.fromisoformat(text)


def compute_server_timings(task: dict) -> tuple[float, float, float]:
    """Return (execution_time_ms, queue_time_ms, server_total_ms) from task JSON."""
    exec_sec = float(task.get("executionTime") or 0.0)
    execution_ms = round(exec_sec * 1000.0, 3)

    submitted = parse_iso_timestamp(task.get("submittedAt"))
    started = parse_iso_timestamp(task.get("startedAt"))
    completed = parse_iso_timestamp(task.get("completedAt"))

    queue_ms = 0.0
    if submitted and started:
        queue_ms = round(max(0.0, (started - submitted).total_seconds() * 1000.0), 3)

    server_total_ms = 0.0
    if submitted and completed:
        server_total_ms = round(
            max(0.0, (completed - submitted).total_seconds() * 1000.0), 3
        )

    return execution_ms, queue_ms, server_total_ms


def validate_payload(
    data: bytes,
    result_format: str,
    expected_rows: Optional[int] = None,
) -> Optional[int]:
    """Verify downloaded bytes match expected format; return parsed row count for JSON/CSV."""
    if result_format == "parquet":
        if len(data) < 12 or data[:4] != b"PAR1" or data[-4:] != b"PAR1":
            raise CetaAPIError(
                f"Corrupted parquet payload ({len(data)} bytes)"
            )
        return None

    if result_format == "json":
        try:
            parsed = json.loads(data.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise CetaAPIError(f"Malformed JSON payload: {exc}") from exc
        if not isinstance(parsed, list):
            raise CetaAPIError("Unexpected JSON result payload")
        row_count = len(parsed)
        if expected_rows is not None and expected_rows > 0 and row_count != expected_rows:
            raise CetaAPIError(
                f"Downloaded json row count ({row_count}) does not match task rowCount ({expected_rows})"
            )
        return row_count

    if result_format == "csv":
        try:
            text = data.decode("utf-8-sig")
        except UnicodeDecodeError as exc:
            raise CetaAPIError(f"Invalid UTF-8 CSV payload: {exc}") from exc
        if not text.strip():
            raise CetaAPIError("Empty CSV payload")
        leading = text.lstrip().lower()
        if leading.startswith(("<!doctype", "<html", "<head", "<body", "<?xml")):
            raise CetaAPIError("Unexpected HTML/XML payload instead of CSV")
        try:
            rows = list(csv.reader(io.StringIO(text, newline=""), strict=True))
        except csv.Error as exc:
            raise CetaAPIError(f"Malformed CSV payload: {exc}") from exc
        if not rows or not rows[0] or any(not col.strip() for col in rows[0]):
            raise CetaAPIError("CSV payload missing valid header")
        header_len = len(rows[0])
        for line_num, row in enumerate(rows[1:], start=2):
            if len(row) != header_len:
                raise CetaAPIError(
                    f"Malformed CSV row {line_num}: expected {header_len} columns, got {len(row)}"
                )
        row_count = len(rows) - 1
        if expected_rows is not None and expected_rows > 0 and row_count != expected_rows:
            raise CetaAPIError(
                f"Downloaded csv row count ({row_count}) does not match task rowCount ({expected_rows})"
            )
        return row_count

    raise CetaAPIError(f"Unsupported result format: {result_format}")


def _retry_after_seconds(headers: dict, default: float) -> float:
    for key, value in headers.items():
        if key.lower() == "retry-after":
            try:
                return max(1.0, float(value))
            except ValueError:
                break
    return default


def default_http_request(
    method: str,
    url: str,
    headers: dict[str, str],
    body: Optional[bytes] = None,
    timeout: float = DEFAULT_TIMEOUT,
) -> tuple[int, dict[str, str], bytes]:
    """Execute an HTTP request using urllib and return (status, headers, raw_bytes)."""
    request = urllib.request.Request(
        url, data=body, headers=headers, method=method
    )
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return response.status, dict(response.headers.items()), response.read()
    except urllib.error.HTTPError as exc:
        return exc.code, dict(exc.headers.items()), exc.read()


class CetaAPIRunner:
    """Execute benchmark queries end to end through the Ceta Research SQL API."""

    def __init__(
        self,
        api_key: str,
        base_url: str = DEFAULT_BASE_URL,
        result_format: str = DEFAULT_FORMAT,
        timeout: int = DEFAULT_TIMEOUT,
        limit: Optional[int] = None,
        memory_mb: Optional[int] = None,
        threads: Optional[int] = None,
        poll_interval: Optional[float] = None,
        max_rate_limit_retries: int = 5,
        http_request: Callable = default_http_request,
        sleep_fn: Callable[[float], None] = time.sleep,
        clock_fn: Callable[[], float] = time.perf_counter,
    ):
        self.api_key = api_key
        self.base_url = base_url.rstrip("/")
        self.result_format = result_format
        self.timeout = timeout
        self.limit = limit
        self.memory_mb = memory_mb
        self.threads = threads
        self.poll_interval = poll_interval
        self.max_rate_limit_retries = max_rate_limit_retries
        self._http = http_request
        self._sleep = sleep_fn
        self._clock = clock_fn

    def _api_headers(self) -> dict[str, str]:
        return {
            "X-API-Key": self.api_key,
            "Content-Type": "application/json",
            "Accept": "application/json",
            "User-Agent": USER_AGENT,
        }

    def _api_json(
        self, method: str, path: str, payload: Optional[dict] = None
    ) -> tuple[int, dict[str, str], dict]:
        body = json.dumps(payload).encode("utf-8") if payload is not None else None
        status, headers, raw = self._http(
            method,
            f"{self.base_url}{path}",
            self._api_headers(),
            body,
            timeout=self.timeout + 30,
        )
        text = raw.decode("utf-8", errors="replace")
        try:
            data = json.loads(text) if text else {}
        except json.JSONDecodeError:
            data = {"raw": text[:500]}
        return status, headers, data

    def _poll_delay(self, poll_index: int) -> float:
        if self.poll_interval is not None:
            return self.poll_interval
        idx = min(poll_index, len(ADAPTIVE_POLL_DELAYS) - 1)
        return ADAPTIVE_POLL_DELAYS[idx]

    def _submit_with_retry(self, sql: str) -> tuple[float, str]:
        """Submit SQL, retrying HTTP 429 before starting the measured timer."""
        options: dict = {"timeout": self.timeout, "format": self.result_format}
        if self.limit is not None:
            options["limit"] = self.limit
        payload: dict = {"query": sql, "options": options}
        if self.memory_mb is not None or self.threads is not None:
            resources: dict = {}
            if self.memory_mb is not None:
                resources["memoryMb"] = self.memory_mb
            if self.threads is not None:
                resources["threads"] = self.threads
            payload["resources"] = resources

        backoff = 10.0
        for attempt in range(self.max_rate_limit_retries + 1):
            start_time = self._clock()
            status, headers, data = self._api_json(
                "POST", "/data-explorer/execute", payload
            )
            if status in (200, 201, 202):
                task_id = data.get("taskId")
                if not task_id:
                    for k, v in headers.items():
                        if k.lower() == "x-task-id":
                            task_id = v
                            break
                if not task_id:
                    raise CetaAPIError("Submit response missing taskId")
                return start_time, task_id
            if status == 429 and attempt < self.max_rate_limit_retries:
                wait = _retry_after_seconds(headers, backoff)
                self._sleep(wait)
                backoff = min(backoff * 2.0, 60.0)
                continue
            detail = data.get("error") or data.get("detail") or data.get("raw") or str(data)
            raise CetaAPIError(f"Submit failed ({status}): {str(detail)[:300]}")

        raise CetaAPIError("Submit failed after rate-limit retries")

    def _sleep_rate_limit(self, headers: dict, default_wait: float) -> float:
        """Sleep for HTTP 429 backoff and return the waited duration in ms."""
        wait_sec = _retry_after_seconds(headers, default_wait)
        t0 = self._clock()
        self._sleep(wait_sec)
        elapsed_ms = (self._clock() - t0) * 1000.0
        return elapsed_ms if elapsed_ms > 0 else wait_sec * 1000.0

    def _poll_task(self, task_id: str) -> tuple[dict, int, int, float]:
        deadline = self._clock() + self.timeout + 30.0
        polls = 0
        rate_retries = 0
        rate_wait_ms = 0.0
        while self._clock() < deadline:
            self._sleep(self._poll_delay(polls))
            polls += 1
            status, headers, task = self._api_json(
                "GET", f"/data-explorer/tasks/{task_id}"
            )
            if status == 429 and rate_retries < self.max_rate_limit_retries:
                rate_retries += 1
                wait_ms = self._sleep_rate_limit(headers, 5.0 * rate_retries)
                rate_wait_ms += wait_ms
                deadline += wait_ms / 1000.0
                continue
            if status != 200:
                detail = task.get("error") or task.get("detail") or str(task)
                raise CetaAPIError(f"Poll failed ({status}): {str(detail)[:300]}")
            if task.get("status") in TERMINAL_STATUSES:
                return task, polls, rate_retries, round(rate_wait_ms, 3)
        return (
            {"status": "poll_timeout", "error": "Polling timed out"},
            polls,
            rate_retries,
            round(rate_wait_ms, 3),
        )

    def _download_artifact(self, artifact_id: str) -> tuple[bytes, int, float]:
        filename = f"result.{self.result_format}"
        path = f"/data-explorer/artifacts/{artifact_id}/download/{filename}?response_type=url"
        max_attempts = 20
        rate_retries = 0
        rate_wait_ms = 0.0

        for attempt in range(max_attempts):
            status, headers, data = self._api_json("GET", path)
            if status == 429 and rate_retries < self.max_rate_limit_retries:
                rate_retries += 1
                rate_wait_ms += self._sleep_rate_limit(headers, 5.0 * rate_retries)
                continue
            if status != 200:
                detail = data.get("error") or data.get("detail") or str(data)
                raise CetaAPIError(f"Download metadata failed ({status}): {str(detail)[:300]}")

            if data.get("available") and data.get("url"):
                file_status, file_headers, raw = self._http(
                    "GET",
                    data["url"],
                    {"User-Agent": USER_AGENT},
                    None,
                    timeout=self.timeout + 60,
                )
                if file_status == 429 and rate_retries < self.max_rate_limit_retries:
                    rate_retries += 1
                    rate_wait_ms += self._sleep_rate_limit(
                        file_headers, 5.0 * rate_retries
                    )
                    continue
                if file_status != 200:
                    raise CetaAPIError(f"Artifact fetch failed ({file_status})")
                return raw, rate_retries, round(rate_wait_ms, 3)

            if data.get("available") is False and attempt < max_attempts - 1:
                retry_after = float(data.get("retryAfter") or 1.0)
                self._sleep(min(retry_after, 1.0))
                continue

            raise CetaAPIError(f"Unexpected download response: {str(data)[:300]}")

        raise CetaAPIError("Artifact was still preparing after retries")

    def fetch_task(self, task_id: str) -> Optional[dict]:
        """Fetch current task status outside timed execution (for cost settlement)."""
        for attempt in range(3):
            try:
                status, headers, task = self._api_json(
                    "GET", f"/data-explorer/tasks/{task_id}"
                )
            except (
                urllib.error.URLError,
                http.client.HTTPException,
                TimeoutError,
                OSError,
                CetaAPIError,
            ):
                if attempt < 2:
                    self._sleep(2.0 * (attempt + 1))
                    continue
                return None
            if status == 200:
                return task
            if status == 429 and attempt < 2:
                self._sleep(_retry_after_seconds(headers, 5.0 * (attempt + 1)))
                continue
            return None
        return None

    def run_query(
        self,
        query_id: str,
        category: str,
        sql: str,
        run_number: int,
        is_cold_start: bool,
    ) -> tuple[CetaBenchmarkResult, Optional[str]]:
        """Execute one query run end to end and return (result, task_id)."""
        task_id: Optional[str] = None
        start_time = self._clock()
        rate_retries = 0
        rate_wait_ms = 0.0
        try:
            start_time, task_id = self._submit_with_retry(sql)
            task, polls, poll_retries, poll_wait_ms = self._poll_task(task_id)
            rate_retries += poll_retries
            rate_wait_ms += poll_wait_ms
            complete_ms = (self._clock() - start_time) * 1000.0
            exec_ms, queue_ms, server_total_ms = compute_server_timings(task)

            if task.get("status") != "completed":
                err = str(task.get("error") or task.get("status") or "Unknown error")
                return (
                    CetaBenchmarkResult(
                        platform="ceta_api",
                        query_id=query_id,
                        query_category=category,
                        run_number=run_number,
                        is_cold_start=is_cold_start,
                        latency_ms=round(complete_ms, 3),
                        complete_latency_ms=round(complete_ms, 3),
                        execution_time_ms=exec_ms,
                        queue_time_ms=queue_ms,
                        server_total_ms=server_total_ms,
                        poll_count=polls,
                        rate_limit_retries=rate_retries,
                        rate_limit_wait_ms=round(rate_wait_ms, 3),
                        result_format=self.result_format,
                        error=err,
                    ),
                    task_id,
                )

            artifact_id = task.get("artifactId")
            if not artifact_id:
                raise CetaAPIError("Completed task missing artifactId")

            dl_start = self._clock()
            raw, dl_retries, dl_wait_ms = self._download_artifact(artifact_id)
            rate_retries += dl_retries
            rate_wait_ms += dl_wait_ms

            raw_row_count = task.get("rowCount")
            expected_rows = (
                int(raw_row_count)
                if raw_row_count is not None and int(raw_row_count) > 0
                else None
            )
            parsed_rows = validate_payload(
                raw, self.result_format, expected_rows=expected_rows
            )
            download_ms = (self._clock() - dl_start) * 1000.0
            total_ms = (self._clock() - start_time) * 1000.0

            row_count = int(raw_row_count or 0)
            if row_count == 0 and parsed_rows is not None:
                row_count = parsed_rows

            cost_val = task.get("cost")
            cost_status = str(task.get("costStatus") or "")

            return (
                CetaBenchmarkResult(
                    platform="ceta_api",
                    query_id=query_id,
                    query_category=category,
                    run_number=run_number,
                    is_cold_start=is_cold_start,
                    latency_ms=round(total_ms, 3),
                    complete_latency_ms=round(complete_ms, 3),
                    download_ms=round(download_ms, 3),
                    execution_time_ms=exec_ms,
                    queue_time_ms=queue_ms,
                    server_total_ms=server_total_ms,
                    poll_count=polls,
                    rate_limit_retries=rate_retries,
                    rate_limit_wait_ms=round(rate_wait_ms, 3),
                    result_bytes=len(raw),
                    rows_returned=row_count,
                    calculated_cost=float(cost_val) if cost_val is not None else None,
                    cost_status=cost_status,
                    result_format=self.result_format,
                ),
                task_id,
            )
        except Exception as exc:
            elapsed_ms = (self._clock() - start_time) * 1000.0
            return (
                CetaBenchmarkResult(
                    platform="ceta_api",
                    query_id=query_id,
                    query_category=category,
                    run_number=run_number,
                    is_cold_start=is_cold_start,
                    latency_ms=round(elapsed_ms, 3),
                    rate_limit_retries=rate_retries,
                    rate_limit_wait_ms=round(rate_wait_ms, 3),
                    result_format=self.result_format,
                    error=str(exc),
                ),
                task_id,
            )


def settle_pending_costs(
    runner: CetaAPIRunner,
    pending: list[tuple[CetaBenchmarkResult, str]],
    sleep_fn: Callable[[float], None] = time.sleep,
    pause_seconds: float = 0.5,
) -> list[tuple[CetaBenchmarkResult, str]]:
    """Poll tasks with pending cost settlement; return any still unsettled."""
    remaining: list[tuple[CetaBenchmarkResult, str]] = []
    for result, task_id in pending:
        if result.error or result.cost_status == "settled":
            continue
        try:
            task = runner.fetch_task(task_id)
        except (
            urllib.error.URLError,
            http.client.HTTPException,
            TimeoutError,
            OSError,
            CetaAPIError,
        ):
            task = None
        if task:
            cost_val = task.get("cost")
            status = str(task.get("costStatus") or "")
            if cost_val is not None:
                result.calculated_cost = float(cost_val)
            if status:
                result.cost_status = status
        if result.cost_status != "settled":
            remaining.append((result, task_id))
        if pause_seconds > 0:
            sleep_fn(pause_seconds)
    return remaining


def parse_query_filter(raw: Optional[str]) -> Optional[list[str]]:
    """Parse --queries; return None when omitted, raise ValueError if blank."""
    if raw is None:
        return None
    parsed = [q.strip().upper() for q in raw.split(",") if q.strip()]
    if not parsed:
        raise ValueError("--queries cannot be empty")
    return list(dict.fromkeys(parsed))


def get_suite_queries(suite: str, query_ids: Optional[list[str]] = None) -> list:
    """Return BenchmarkQuery objects for core (Q01-Q42) or wide_scan (Q43-Q57)."""
    if suite == "core":
        queries = get_queries_for_platform("ceta_api")
    elif suite == "wide_scan":
        queries = get_wide_scan_queries("duckdb")
    else:
        raise ValueError(f"Unknown suite: {suite}")

    if query_ids is not None:
        if not query_ids:
            raise ValueError("query_ids cannot be empty")
        wanted = set(query_ids)
        queries = [q for q in queries if q.id in wanted]
    return queries


def select_suite_queries(
    suites: list[str], query_ids: Optional[list[str]] = None
) -> list[tuple[str, list]]:
    """Select queries across suites, rejecting unknown IDs before execution."""
    per_suite = [(suite, get_suite_queries(suite, query_ids)) for suite in suites]
    if query_ids is not None:
        matched = {q.id for _, qs in per_suite for q in qs}
        unknown = [qid for qid in dict.fromkeys(query_ids) if qid not in matched]
        if unknown:
            raise ValueError(
                f"Unknown query ID(s) for suite(s) {', '.join(suites)}: {', '.join(unknown)}"
            )
    return [(suite, qs) for suite, qs in per_suite if qs]


def write_results_csv(results: list[CetaBenchmarkResult], csv_path: Path) -> Path:
    """Write benchmark results to CSV using the shared schema."""
    csv_path.parent.mkdir(parents=True, exist_ok=True)
    with open(csv_path, "w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=CSV_FIELDNAMES)
        writer.writeheader()
        for row in results:
            writer.writerow(asdict(row))
    return csv_path


def print_suite_summary(suite: str, results: list[CetaBenchmarkResult]) -> None:
    """Print concise summary statistics for a completed suite."""
    valid = [r for r in results if not r.error]
    unthrottled = [
        r for r in valid if r.rate_limit_retries == 0 and r.rate_limit_wait_ms == 0
    ]
    throttled_count = len(valid) - len(unthrottled)
    warm = [r for r in unthrottled if not r.is_cold_start]
    cold = [r for r in unthrottled if r.is_cold_start]
    errors = [r for r in results if r.error]

    print(f"\n{'=' * 70}")
    print(f"CETA RESEARCH API SUMMARY ({suite})")
    print(f"{'=' * 70}")
    print(f"  Completed runs: {len(valid)}/{len(results)} (errors: {len(errors)})")
    if throttled_count:
        print(
            f"  Throttled runs: {throttled_count} "
            "(post-submission HTTP 429; excluded from latency summary)"
        )
    if warm:
        warm_e2e = [r.latency_ms for r in warm]
        warm_exec = [r.execution_time_ms for r in warm]
        warm_srv = [r.server_total_ms for r in warm if r.server_total_ms > 0]
        print(
            f"  Warm E2E latency:  median {statistics.median(warm_e2e):.1f} ms | "
            f"mean {statistics.mean(warm_e2e):.1f} ms"
        )
        print(
            f"  Warm server exec:  median {statistics.median(warm_exec):.1f} ms | "
            f"mean {statistics.mean(warm_exec):.1f} ms"
        )
        if warm_srv:
            print(
                f"  Warm server total: median {statistics.median(warm_srv):.1f} ms"
            )
    if cold:
        cold_e2e = [r.latency_ms for r in cold]
        print(
            f"  Cold E2E latency:  median {statistics.median(cold_e2e):.1f} ms | "
            f"mean {statistics.mean(cold_e2e):.1f} ms"
        )
    settled = [
        r for r in valid if r.cost_status == "settled" and r.calculated_cost is not None
    ]
    unsettled_count = len(valid) - len(settled)
    if settled:
        total_cost = sum(r.calculated_cost for r in settled if r.calculated_cost is not None)
        avg_cost = total_cost / len(settled)
        print(
            f"  Settled cost:      ${total_cost:.4f} total "
            f"(${avg_cost:.6f}/query across {len(settled)} settled runs)"
        )
    if unsettled_count:
        print(
            f"  Unsettled costs:   {unsettled_count}/{len(valid)} runs pending settlement "
            "(excluded from cost averages)"
        )


def run_suite(
    runner: CetaAPIRunner,
    suite: str,
    queries: list,
    runs: int,
    track_cold_start: bool,
    pause_seconds: float,
    output_dir: Path,
) -> tuple[list[CetaBenchmarkResult], Path]:
    """Run all queries in a suite and save incrementally to CSV."""
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    prefix = "ceta_api_benchmark" if suite == "core" else "wide_scan_ceta_api"
    csv_path = output_dir / f"{prefix}_{timestamp}.csv"

    results: list[CetaBenchmarkResult] = []
    pending_costs: list[tuple[CetaBenchmarkResult, str]] = []

    print(f"\n{'=' * 70}")
    print(f"Ceta Research API Benchmark - {suite} ({len(queries)} queries)")
    print(f"{'=' * 70}")

    first_request = True
    for query in queries:
        sql = query.sql_template.format(table_prefix="").strip()
        print(f"\n  {query.id}: {query.name} ({query.category})")

        run_plan = []
        if track_cold_start:
            run_plan.append((0, True))
        for idx in range(1, runs + 1):
            run_plan.append((idx, False))

        query_pending: list[tuple[CetaBenchmarkResult, str]] = []
        for run_num, is_cold in run_plan:
            if not first_request and pause_seconds > 0:
                runner._sleep(pause_seconds)
            first_request = False

            label = "Cold" if is_cold else f"Run {run_num}/{runs}"
            print(f"    {label}...", end=" ", flush=True)
            res, task_id = runner.run_query(
                query.id, query.category, sql, run_num, is_cold
            )
            results.append(res)
            if res.error:
                print(f"ERROR: {res.error[:80]}")
            else:
                throttle_note = (
                    f" [429 retries={res.rate_limit_retries}, wait={res.rate_limit_wait_ms:.0f}ms]"
                    if res.rate_limit_retries
                    else ""
                )
                print(
                    f"e2e={res.latency_ms:.0f}ms "
                    f"(exec={res.execution_time_ms:.0f}ms, dl={res.download_ms:.0f}ms) | "
                    f"rows={res.rows_returned} | bytes={res.result_bytes}{throttle_note}"
                )
                if task_id and res.cost_status != "settled":
                    query_pending.append((res, task_id))

        # Checkpoint completed measurements before settlement network calls.
        write_results_csv(results, csv_path)

        if query_pending:
            runner._sleep(max(1.5, pause_seconds))
            still_pending = settle_pending_costs(
                runner, query_pending, sleep_fn=runner._sleep, pause_seconds=0.4
            )
            pending_costs.extend(still_pending)
            write_results_csv(results, csv_path)

    if pending_costs:
        runner._sleep(3.0)
        unresolved = settle_pending_costs(
            runner, pending_costs, sleep_fn=runner._sleep, pause_seconds=0.5
        )
        write_results_csv(results, csv_path)
        if unresolved:
            print(
                f"\nWarning: {len(unresolved)} run(s) remained unsettled after final cost settlement pass."
            )

    print_suite_summary(suite, results)
    print(f"\nSaved: {csv_path}")
    return results, csv_path


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Run benchmark queries end to end against the Ceta Research SQL API"
    )
    parser.add_argument(
        "--suite",
        choices=["core", "wide_scan", "all"],
        default="core",
        help="Query suite: core (Q01-Q42), wide_scan (Q43-Q57), or all (default: core)",
    )
    parser.add_argument(
        "--queries",
        type=str,
        default=None,
        help="Comma-separated query IDs to run (e.g. Q01,Q02)",
    )
    parser.add_argument(
        "--runs",
        type=int,
        default=3,
        help="Number of warm runs per query (default: 3)",
    )
    parser.add_argument(
        "--no-cold-start",
        action="store_true",
        help="Skip the initial cold-start run (run_number=0)",
    )
    parser.add_argument(
        "--format",
        choices=["parquet", "json", "csv"],
        default=DEFAULT_FORMAT,
        help="Result download format (default: parquet)",
    )
    parser.add_argument(
        "--timeout",
        type=int,
        default=DEFAULT_TIMEOUT,
        help=f"Per-query timeout in seconds (default: {DEFAULT_TIMEOUT})",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Optional row limit passed in query options (default: omit server limit)",
    )
    parser.add_argument(
        "--memory-mb",
        type=int,
        default=None,
        help="Optional server memory allocation in MB (default: server default)",
    )
    parser.add_argument(
        "--threads",
        type=int,
        default=None,
        help="Optional server thread count (default: server default)",
    )
    parser.add_argument(
        "--poll-interval",
        type=float,
        default=None,
        help="Fixed poll interval in seconds (default: adaptive 0.15s-1.0s)",
    )
    parser.add_argument(
        "--pause-seconds",
        type=float,
        default=DEFAULT_PAUSE_SECONDS,
        help=f"Delay between runs to respect API rate limits (default: {DEFAULT_PAUSE_SECONDS})",
    )
    parser.add_argument(
        "--base-url",
        type=str,
        default=os.environ.get("CR_BASE_URL", DEFAULT_BASE_URL),
        help=f"Ceta Research API base URL (default: {DEFAULT_BASE_URL})",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=RESULTS_DIR,
        help="Directory for output CSV files (default: repository results/)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print selected queries without calling the API",
    )
    return parser


def main(argv: Optional[list[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    suites = ["core", "wide_scan"] if args.suite == "all" else [args.suite]
    try:
        query_ids = parse_query_filter(args.queries)
        selected_suites = select_suite_queries(suites, query_ids)
    except ValueError as exc:
        parser.error(str(exc))

    if args.dry_run:
        for suite, queries in selected_suites:
            print(f"Suite: {suite} ({len(queries)} queries)")
            for q in queries:
                print(f"  {q.id} [{q.category}]: {q.name}")
        return 0

    api_key = os.environ.get("CR_API_KEY", "").strip()
    if not api_key:
        parser.error("Set CR_API_KEY in the environment before running live queries")

    runner = CetaAPIRunner(
        api_key=api_key,
        base_url=args.base_url,
        result_format=args.format,
        timeout=args.timeout,
        limit=args.limit,
        memory_mb=args.memory_mb,
        threads=args.threads,
        poll_interval=args.poll_interval,
    )

    for suite, queries in selected_suites:
        run_suite(
            runner=runner,
            suite=suite,
            queries=queries,
            runs=args.runs,
            track_cold_start=not args.no_cold_start,
            pause_seconds=args.pause_seconds,
            output_dir=args.output_dir,
        )

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
