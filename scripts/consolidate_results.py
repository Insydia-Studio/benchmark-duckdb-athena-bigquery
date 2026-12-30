#!/usr/bin/env python3
"""
Consolidate all benchmark results and generate final report.

Combines:
- Original 42 queries (Q01-Q42)
- Wide scan queries (Q43-Q57)
"""

import csv
import json
import statistics

from report_metrics import (
    ELAPSED_EXEC_PLATFORMS,
    format_hosted_timing_table,
    is_throttled_row,
    parse_optional_float,
    summarize_hosted_timing,
    summarize_platform_costs,
)
from result_files import FILES as ORIGINAL_FILES, OUTPUT_DIR, PLATFORM_NAMES, RESULTS_DIR, SCRIPTS_DIR


def _fmt_money(value, decimals=4):
    if value is None:
        return "pending"
    return f"${value:.{decimals}f}"


def find_latest_wide_scan(platform):
    """Include older runner output from scripts/results when picking the latest run."""
    pattern = f"wide_scan_{platform}_*.csv"
    folders = (RESULTS_DIR, SCRIPTS_DIR / "results")
    files = (path for folder in folders for path in folder.glob(pattern))
    return max(files, key=lambda path: (path.stat().st_mtime_ns, path.name), default=None)


def load_csv(path, platform_override=None):
    """Load CSV and return list of dicts."""
    results = []
    with open(path) as f:
        reader = csv.DictReader(f)
        for row in reader:
            platform = platform_override or row.get("platform", "unknown")
            exec_ms = float(row.get("execution_time_ms", 0) or 0)
            slot_ms = float(
                row.get("slot_ms", 0)
                or (exec_ms if platform == "bigquery" else 0)
                or 0
            )
            r = {
                "platform": platform,
                "query_id": row.get("query_id", ""),
                "query_category": row.get("query_category", ""),
                "run_number": int(row.get("run_number", 0) or 0),
                "is_cold_start": row.get("is_cold_start", "False") == "True",
                "latency_ms": float(row.get("latency_ms", 0) or 0),
                "complete_latency_ms": parse_optional_float(row.get("complete_latency_ms")),
                "download_ms": parse_optional_float(row.get("download_ms")),
                "execution_time_ms": exec_ms,
                "queue_time_ms": parse_optional_float(row.get("queue_time_ms")),
                "slot_ms": slot_ms,
                "rate_limit_retries": int(row.get("rate_limit_retries", 0) or 0),
                "rate_limit_wait_ms": float(row.get("rate_limit_wait_ms", 0) or 0),
                "bytes_scanned": int(row.get("bytes_scanned", 0) or 0),
                "bytes_billed": int(row.get("bytes_billed", 0) or 0),
                "calculated_cost": parse_optional_float(row.get("calculated_cost")),
                "cost_status": (row.get("cost_status") or "").strip(),
                "error": row.get("error", ""),
            }
            results.append(r)
    return results


def analyze_results(results):
    """Analyze results and return summary stats."""
    valid = [r for r in results if not r["error"]]
    unthrottled = [r for r in valid if not is_throttled_row(r)]
    throttled_runs = len(valid) - len(unthrottled)
    warm = [r for r in unthrottled if not r["is_cold_start"]]
    cold = [r for r in unthrottled if r["is_cold_start"]]

    if not warm:
        return None

    platform = valid[0]["platform"]
    warm_latencies = [r["latency_ms"] for r in warm]
    cold_latencies = [r["latency_ms"] for r in cold]
    bytes_scanned = [r["bytes_scanned"] for r in valid if r["bytes_scanned"] > 0]
    cost_info = summarize_platform_costs(platform, valid)

    stats = {
        "total_runs": len(results),
        "total_queries": len(valid),
        "throttled_runs": throttled_runs,
        "warm_median": round(statistics.median(warm_latencies), 0),
        "warm_mean": round(statistics.mean(warm_latencies), 0),
        "cold_median": round(statistics.median(cold_latencies), 0) if cold_latencies else 0,
        "total_cost": cost_info["total_cost"],
        "avg_cost": cost_info["avg_cost"],
        "settled_cost_queries": cost_info["settled_cost_queries"],
        "unsettled_cost_queries": cost_info["unsettled_cost_queries"],
        "total_bytes_gb": round(sum(bytes_scanned) / (1024**3), 2) if bytes_scanned else 0,
    }

    if platform in ELAPSED_EXEC_PLATFORMS:
        warm_exec = [r["execution_time_ms"] for r in warm if r["execution_time_ms"] > 0]
        if warm_exec:
            stats["warm_exec_median"] = round(statistics.median(warm_exec), 0)
    elif platform == "bigquery":
        warm_slot = [r["slot_ms"] for r in warm if r["slot_ms"] > 0]
        if warm_slot:
            stats["warm_slot_ms_median"] = round(statistics.median(warm_slot), 0)

    if platform == "ceta_api":
        hosted = summarize_hosted_timing(results)
        if hosted:
            stats["warm_complete_median"] = hosted["warm_complete_median"]
            stats["warm_queue_median"] = hosted["warm_queue_median"]
            stats["warm_download_median"] = hosted["warm_download_median"]

    return stats


def print_results_summary(combined):
    """Reproduce the README, which reports provider charges only for cloud/hosted runs."""
    print("\n| Platform | Avg Cost/Query | Warm Median | Data Scanned |")
    print("|----------|----------------|-------------|--------------|")
    for platform in ["athena", "duckdb_local", "bigquery", "duckdb_r2", "ceta_api"]:
        if platform not in combined:
            continue
        stats = combined[platform]
        cost = scanned = "-"
        if platform in ("athena", "bigquery"):
            cost = _fmt_money(stats["avg_cost"], 4)
            scanned = f"{stats['total_bytes_gb']:,.0f} GB"
        elif platform == "ceta_api":
            cost = _fmt_money(stats["avg_cost"], 4)
        print(f"| {PLATFORM_NAMES[platform]} | {cost} | {stats['warm_median']:,.0f} ms | {scanned} |")


def main():
    print("=" * 60)
    print("CONSOLIDATED BENCHMARK ANALYSIS")
    print("=" * 60)

    all_results = {}
    summary = {}

    # Load original results
    print("\n--- Original Queries (Q01-Q42) ---")
    for platform, path in ORIGINAL_FILES.items():
        if path.exists():
            # The published summary pools every recorded DuckDB configuration.
            results = load_csv(path, platform)

            all_results[f"{platform}_original"] = results
            stats = analyze_results(results)
            if stats:
                summary[f"{platform}_original"] = stats
                extra = ""
                if stats["unsettled_cost_queries"]:
                    extra += f" ({stats['unsettled_cost_queries']} unsettled)"
                print(
                    f"{PLATFORM_NAMES[platform]}: {stats['total_queries']} queries, "
                    f"{_fmt_money(stats['total_cost'], 4)} total, "
                    f"{_fmt_money(stats['avg_cost'], 6)}/query{extra}"
                )

    # Load wide scan results
    print("\n--- Wide Scan Queries (Q43-Q57) ---")
    for platform in ["bigquery", "athena", "ceta_api"]:
        path = find_latest_wide_scan(platform)
        if path:
            results = load_csv(path)
            all_results[f"{platform}_wide"] = results
            stats = analyze_results(results)
            if stats:
                summary[f"{platform}_wide"] = stats
                extra = ""
                if stats["unsettled_cost_queries"]:
                    extra += f" ({stats['unsettled_cost_queries']} unsettled)"
                print(
                    f"{PLATFORM_NAMES[platform]}: {stats['total_queries']} queries, "
                    f"{_fmt_money(stats['total_cost'], 4)} total, "
                    f"{_fmt_money(stats['avg_cost'], 6)}/query{extra}"
                )

    # Combined analysis
    print("\n" + "=" * 60)
    print("COMBINED RESULTS (Original + Wide Scan)")
    print("=" * 60)

    combined = {}
    for platform in ["bigquery", "athena", "ceta_api"]:
        orig = all_results.get(f"{platform}_original", [])
        wide = all_results.get(f"{platform}_wide", [])
        all_data = orig + wide
        stats = analyze_results(all_data)
        if stats:
            combined[platform] = stats
            print(f"\n{PLATFORM_NAMES[platform]}:")
            print(f"  Total queries: {stats['total_queries']}")
            print(f"  Warm median: {stats['warm_median']}ms")
            print(f"  Total cost: {_fmt_money(stats['total_cost'], 4)}")
            print(f"  Avg cost/query: {_fmt_money(stats['avg_cost'], 6)}")
            if stats["unsettled_cost_queries"]:
                print(
                    f"  Unsettled costs: {stats['unsettled_cost_queries']}/{stats['total_queries']} "
                    "runs pending settlement (excluded from cost averages)"
                )
            if stats["throttled_runs"]:
                print(
                    f"  Throttled runs: {stats['throttled_runs']} "
                    "(excluded from latency medians)"
                )
            print(f"  Data scanned: {stats['total_bytes_gb']} GB")

    # The published comparison uses only Q01-Q42 for DuckDB.
    for platform in ["duckdb_local", "duckdb_r2"]:
        if f"{platform}_original" in summary:
            combined[platform] = summary[f"{platform}_original"]
            stats = combined[platform]
            print(f"\n{PLATFORM_NAMES[platform]}:")
            print(f"  Total queries: {stats['total_queries']}")
            print(f"  Warm median: {stats['warm_median']}ms")
            print(f"  Total cost: {_fmt_money(stats['total_cost'], 4)}")
            print(f"  Avg cost/query: {_fmt_money(stats['avg_cost'], 6)}")

    # Hosted API Timing Breakdown (Core / Wide Scan / Combined)
    hosted_breakdown = {}
    hosted_entries = []
    ceta_orig = all_results.get("ceta_api_original", [])
    ceta_wide = all_results.get("ceta_api_wide", [])
    for key, label, rows in (
        ("core", "Core (Q01-Q42)", ceta_orig),
        ("wide_scan", "Wide Scan (Q43-Q57)", ceta_wide),
        ("combined", "Combined (Q01-Q57)", ceta_orig + ceta_wide),
    ):
        breakdown = summarize_hosted_timing(rows)
        if breakdown:
            hosted_breakdown[key] = breakdown
            hosted_entries.append((label, breakdown))

    hosted_table = format_hosted_timing_table(hosted_entries) if hosted_entries else ""
    if hosted_table:
        print("\n" + "=" * 60)
        print("HOSTED API TIMING BREAKDOWN (Ceta Research API)")
        print("=" * 60)
        print("\n" + hosted_table)

    # Final comparison table
    print("\n" + "=" * 60)
    print("FINAL COST COMPARISON")
    print("=" * 60)
    print("\n| Platform | Queries | Avg $/Query | Warm Median |")
    print("|----------|---------|-------------|-------------|")

    for platform in ["duckdb_local", "duckdb_r2", "ceta_api", "bigquery", "athena"]:
        if platform in combined:
            s = combined[platform]
            print(
                f"| {PLATFORM_NAMES[platform]} | {s['total_queries']} "
                f"| {_fmt_money(s['avg_cost'], 4)} | {s['warm_median']:.0f}ms |"
            )

    print_results_summary(combined)

    # Save consolidated summary
    OUTPUT_DIR.mkdir(exist_ok=True)
    output = {
        "original": summary,
        "combined": combined,
        "hosted_timing_breakdown": hosted_breakdown,
        "tables": {
            "hosted_timing_breakdown": hosted_table,
        },
        "comparison": {
            platform: {
                "name": PLATFORM_NAMES[platform],
                "avg_cost_per_query": combined[platform]["avg_cost"],
                "warm_median_ms": combined[platform]["warm_median"],
                "total_queries": combined[platform]["total_queries"],
            }
            for platform in combined
        },
    }

    with open(OUTPUT_DIR / "consolidated_summary.json", "w") as f:
        json.dump(output, f, indent=2)
    print(f"\nSaved: {OUTPUT_DIR / 'consolidated_summary.json'}")


if __name__ == "__main__":
    main()
