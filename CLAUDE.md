# CLAUDE.md

## Before you change anything

- Don't run a benchmark to "test" a change: each run queries billed cloud services or needs the local dataset.
- Don't commit result files from a local run unless the change is meant to publish new results.

<!-- shared:public-rules v3. Every public repo of ours carries this block word for word; change it in all of them at once, never in one repo alone. -->
## Rules for every change

- Never commit a server address, or anything else that isn't meant to be public.
- Treat the default branch as released code: it can reach users without a further step.
- One copy of everything. Never copy a block of code: reuse it, or move it into a shared helper. Instructions follow the same rule: each rule lives in one file and other files point to it, so nothing can drift apart. Keep files and functions small, and write a code comment only where the code needs one.
<!-- /shared:public-rules -->

## What this is

A benchmark of analytical query performance across DuckDB (local SSD and Cloudflare R2), BigQuery, Athena, and the hosted Ceta Research SQL API on ~20GB of financial time-series Parquet data. It holds the runner scripts, the query set (Q01-Q57) and the published result CSVs. `README.md` has the results summary, dataset and run instructions.

## Layout

- `scripts/`: runners, query definitions, analysis scripts and table DDL. Scripts import each other by bare module name (`from queries import ...`).
- `scripts/queries.py`: core queries Q01-Q42. `queries_platform.py` holds per-platform SQL overrides. `queries_wide_scan.py` holds Q43-Q57.
- `scripts/run_ceta_api_benchmark.py`: Ceta Research hosted SQL API runner (stdlib only, Q01-Q57).
- `scripts/run_cloud_benchmark.py`: BigQuery and Athena runner.
- `scripts/run_duckdb_local_benchmark.py`, `run_duckdb_r2_benchmark.py`, `run_duckdb_wide_scan_benchmark.py`: DuckDB runners.
- `scripts/run_wide_scan_benchmark.py`: wide scan runner for all platforms.
- `scripts/analyze_all_results.py`, `consolidate_results.py`: turn result CSVs into summary JSON and Markdown tables, sharing metrics helpers in `scripts/report_metrics.py`.
- `scripts/result_files.py` defines the published inputs and report paths. `scripts/r2_config.py` checks the R2 settings for both DuckDB runners that use R2.
- `tests/test_reproduction.py` checks the reports, cloud output paths and command line behavior offline. `tests/test_ceta_api_benchmark.py` tests the Ceta Research API runner offline with mocked HTTP.
- `scripts/setup_athena.sql`, `setup_bigquery.sql`: one-time table DDL, run by hand in each console.
- `results/`: the 10 published result CSVs. Treat them as data, not code.

## Setup from a fresh clone

The reports and tests need only the Python standard library. See [Reproduce the results](README.md#reproduce-the-results) for both commands. For the benchmark runners, these setup steps were checked with Python 3.11.

```bash
python3.11 -m venv .venv
.venv/bin/pip install duckdb google-cloud-bigquery boto3
```

- The local DuckDB runner imports `duckdb` at startup. The DuckDB R2 and wide scan runners can print help without DuckDB or credentials. Cloud queries need `boto3` for Athena or `google-cloud-bigquery` for BigQuery.
- Every real run needs credentials or data (not run here):
  - BigQuery: `GOOGLE_APPLICATION_CREDENTIALS` and `GCP_PROJECT`.
  - Athena: AWS credentials in the environment.
  - R2: `R2_ENDPOINT`, `R2_ACCESS_KEY_ID`, `R2_SECRET_ACCESS_KEY`, `R2_BUCKET`.
  - DuckDB local: a local copy of the Parquet data, passed with `--local-data-path`.
  - Ceta Research API: `CR_API_KEY` (stdlib only, no extra packages needed).

## Tests and CI gates

This repository has no CI. Run the offline suite by hand from the repository root with `python3 -m unittest discover -s tests`. The following additional checks need no credentials.

```bash
.venv/bin/python -m py_compile scripts/*.py
.venv/bin/python scripts/run_ceta_api_benchmark.py --help
.venv/bin/python scripts/run_ceta_api_benchmark.py --suite all --dry-run
.venv/bin/python scripts/run_cloud_benchmark.py --help
.venv/bin/python scripts/run_duckdb_local_benchmark.py --help
.venv/bin/python scripts/run_duckdb_r2_benchmark.py --help
.venv/bin/python scripts/run_duckdb_wide_scan_benchmark.py --help
.venv/bin/python scripts/run_wide_scan_benchmark.py --help
.venv/bin/python scripts/queries_wide_scan.py
```

## How changes ship

Nothing builds or deploys. A merge to `main` publishes the scripts and the CSVs in this public repo, and nothing else.

## Gotchas

- The scripts carry default cloud project, bucket and local data path values; R2 has none. Pass your own through the env vars and flags above.
- Athena database, workgroup, output location and region are module constants in `run_cloud_benchmark.py` and `run_wide_scan_benchmark.py`, with no flag or env var. `run_wide_scan_benchmark.py` also hard-codes its DuckDB data path (`DUCKDB_LOCAL_DATA`).
- `run_cloud_benchmark.py` and `run_wide_scan_benchmark.py` default to the repository's `results/` folder. The DuckDB runners default to `results/` relative to the working directory. All runners except `run_wide_scan_benchmark.py` accept `--output-dir`.
- Both analysis scripts read the published core CSVs in the repository's `results/` folder and write to the ignored `scripts/content/` folder. See [Reproduce the results](README.md#reproduce-the-results) for how consolidation selects cloud wide scans across both results folders.
- `run_wide_scan_benchmark.py --platforms all` runs bigquery, athena and duckdb_local only. Name `duckdb_r2` explicitly.
- `run_cloud_benchmark.py --queries` defaults to `Q01` only.
