"""Shared metrics and formatting helpers for benchmark report scripts."""

from __future__ import annotations

import statistics
from typing import Any, Optional

# BigQuery populates execution_time_ms with job.slot_millis (aggregate slot
# compute time, not elapsed execution time). Only these platforms record
# server-side elapsed execution time in execution_time_ms.
ELAPSED_EXEC_PLATFORMS = frozenset({"athena", "ceta_api"})


def _get_field(row: Any, name: str, default: Any = None) -> Any:
    if isinstance(row, dict):
        return row.get(name, default)
    return getattr(row, name, default)


def parse_optional_float(value: Any) -> Optional[float]:
    """Parse a CSV numeric field as float, preserving blank/missing values as None."""
    if value is None:
        return None
    text = str(value).strip()
    if not text:
        return None
    return float(text)


def is_throttled_row(row: Any) -> bool:
    """Return True if a run incurred post-submission HTTP 429 retry backoff."""
    retries = int(_get_field(row, "rate_limit_retries", 0) or 0)
    wait_ms = float(_get_field(row, "rate_limit_wait_ms", 0.0) or 0.0)
    return retries > 0 or wait_ms > 0.0


def summarize_platform_costs(platform: str, valid_rows: list[Any]) -> dict[str, Any]:
    """Compute cost totals and averages, excluding unsettled Ceta API charges."""
    if platform == "ceta_api":
        cost_rows = [
            r
            for r in valid_rows
            if _get_field(r, "cost_status", "") == "settled"
            and _get_field(r, "calculated_cost") is not None
        ]
        unsettled_count = len(valid_rows) - len(cost_rows)
    else:
        cost_rows = list(valid_rows)
        unsettled_count = 0

    if cost_rows:
        total = sum(float(_get_field(r, "calculated_cost") or 0.0) for r in cost_rows)
        total_cost: Optional[float] = round(total, 4)
        avg_cost: Optional[float] = round(total / len(cost_rows), 6)
    else:
        total_cost = None if platform == "ceta_api" else 0.0
        avg_cost = None if platform == "ceta_api" else 0.0

    return {
        "cost_rows": cost_rows,
        "settled_cost_queries": len(cost_rows),
        "unsettled_cost_queries": unsettled_count,
        "total_cost": total_cost,
        "avg_cost": avg_cost,
    }


def summarize_hosted_timing(rows: list[Any]) -> Optional[dict[str, Any]]:
    """Summarize Ceta Research API end-to-end, submit-to-complete, exec, queue and download timings."""
    if not rows:
        return None

    valid = [r for r in rows if not _get_field(r, "error", "")]
    unthrottled = [r for r in valid if not is_throttled_row(r)]
    throttled_count = len(valid) - len(unthrottled)
    warm = [r for r in unthrottled if not _get_field(r, "is_cold_start", False)]

    if not warm:
        return None

    cost_info = summarize_platform_costs("ceta_api", valid)

    def _median_field(field_name: str, allow_zero: bool = False) -> float:
        vals = []
        for r in warm:
            val = _get_field(r, field_name)
            if val is None:
                continue
            num = float(val)
            if allow_zero or num > 0:
                vals.append(num)
        return round(statistics.median(vals), 0) if vals else 0.0

    return {
        "successful_runs": len(valid),
        "total_runs": len(rows),
        "warm_runs": len(warm),
        "throttled_runs": throttled_count,
        "warm_e2e_median": round(
            statistics.median(float(_get_field(r, "latency_ms", 0.0) or 0.0) for r in warm),
            0,
        ),
        "warm_complete_median": _median_field("complete_latency_ms"),
        "warm_exec_median": _median_field("execution_time_ms"),
        "warm_queue_median": _median_field("queue_time_ms", allow_zero=True),
        "warm_download_median": _median_field("download_ms"),
        "settled_cost_queries": cost_info["settled_cost_queries"],
        "unsettled_cost_queries": cost_info["unsettled_cost_queries"],
        "avg_settled_cost": cost_info["avg_cost"],
    }


def format_hosted_timing_table(entries: list[tuple[str, dict[str, Any]]]) -> str:
    """Format the Hosted API Timing Breakdown Markdown table matching README.md."""
    lines = [
        "| Suite | Successful Runs | Warm E2E Median | Warm Submit-to-Complete | Warm Server Exec | Warm Queue + Download | Avg Settled Cost |",
        "|-------|-----------------|-----------------|-------------------------|------------------|-----------------------|------------------|",
    ]
    for label, stats in entries:
        avg_cost = stats.get("avg_settled_cost")
        cost_str = f"${avg_cost:.4f}" if avg_cost is not None else "pending"
        lines.append(
            f"| {label} "
            f"| {stats['successful_runs']} / {stats['total_runs']} "
            f"| {stats['warm_e2e_median']:,.0f} ms "
            f"| {stats['warm_complete_median']:,.0f} ms "
            f"| {stats['warm_exec_median']:,.0f} ms "
            f"| {stats['warm_queue_median']:,.0f} ms + {stats['warm_download_median']:,.0f} ms "
            f"| {cost_str} |"
        )
    return "\n".join(lines)
