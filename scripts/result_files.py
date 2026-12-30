"""Paths for the analysis scripts and both cloud benchmark runners."""

from pathlib import Path

SCRIPTS_DIR = Path(__file__).resolve().parent
RESULTS_DIR = SCRIPTS_DIR.parent / "results"
OUTPUT_DIR = SCRIPTS_DIR / "content"

FILES = {
    "duckdb_local": RESULTS_DIR / "duckdb_local_benchmark_20260125_162021.csv",
    "duckdb_r2": RESULTS_DIR / "duckdb_r2_benchmark_20260125_181354.csv",
    "bigquery": RESULTS_DIR / "cloud_benchmark_20260125_205503.csv",
    "athena": RESULTS_DIR / "athena_benchmark_20260126_complete.csv",
    "ceta_api": RESULTS_DIR / "ceta_api_benchmark_20261230_161206.csv",
}

PLATFORM_NAMES = {
    "duckdb_local": "DuckDB (Local SSD)",
    "duckdb_r2": "DuckDB + R2",
    "bigquery": "BigQuery",
    "athena": "Athena",
    "ceta_api": "Ceta Research API",
}
