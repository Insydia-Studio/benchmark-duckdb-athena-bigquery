# Cloud Data Platform Benchmark: DuckDB vs BigQuery vs Athena vs Ceta Research API

Benchmark comparing analytical query performance across DuckDB (local SSD and Cloudflare R2), BigQuery, Athena, and the hosted Ceta Research SQL API on ~20GB of financial time-series data in Parquet format.

## Results Summary

| Platform | Avg Cost/Query | Warm Median | Data Scanned |
|----------|----------------|-------------|--------------|
| Athena | $0.0064 | 4,211 ms | 277 GB |
| DuckDB (Local SSD) | - | 505 ms | - |
| BigQuery | $0.0282 | 2,775 ms | 1,140 GB |
| DuckDB + R2 | - | 881 ms | - |
| Ceta Research API | $0.0152 | 4,806 ms | - |

**Key findings:**
- Self-hosted DuckDB is 5-8x faster than cloud platforms
- BigQuery scans 4x more data than Athena (same $5/TB pricing)
- Wide scans (SELECT *) eliminate cost differences between cloud platforms
- DuckDB + remote storage has large cold start overhead (~538% on the small configuration)
- R2 offers 35% cheaper storage with zero egress fees
- Ceta Research API runs 46% cheaper per query than BigQuery ($0.0152 vs $0.0282) with 2% cold start overhead and 15/15 passing wide scans, while adding ~900 ms of HTTP queueing, polling, and Parquet download overhead on top of server DuckDB execution

## Hosted API Timing Breakdown (Ceta Research API)

On 2026-12-30 UTC (`16:12:06Z` to `16:48:43Z`), the full 57-query benchmark (Q01-Q42 core and Q43-Q57 wide scan, 1 cold start plus 3 warm runs per query) was timed end to end against `https://api.cetaresearch.com/api/v1` using default hosted resources and native Parquet result downloads.

| Suite | Successful Runs | Warm E2E Median | Warm Submit-to-Complete | Warm Server Exec | Warm Queue + Download | Avg Settled Cost |
|-------|-----------------|-----------------|-------------------------|------------------|-----------------------|------------------|
| Core (Q01-Q42) | 164 / 168 | 3,835 ms | 3,567 ms | 2,877 ms | 66 ms + 262 ms | $0.0122 |
| Wide Scan (Q43-Q57) | 60 / 60 | 9,537 ms | 9,192 ms | 8,584 ms | 72 ms + 337 ms | $0.0234 |
| Combined (Q01-Q57) | 224 / 228 | 4,806 ms | 4,249 ms | 3,332 ms | 67 ms + 283 ms | $0.0152 |

The Ceta Research API figures in Results Summary measure full wall-clock end-to-end HTTP round-trip latency (`POST /data-explorer/execute`, adaptive task status polling, presigned R2 URL fetch, and complete Parquet download validation). The baseline platforms measure narrower timing boundaries: DuckDB Local and DuckDB + R2 record DuckDB profiling latency (falling back to wall time), Athena stops its clock when query execution succeeds before fetching rows, and BigQuery stops before row materialization on core queries (Q01-Q42) while materializing rows before stopping on wide scans (Q43-Q57). The Ceta Research API CSVs also record `complete_latency_ms` (submit until `status=completed`, closest to Athena and BigQuery core job wait), `download_ms`, server-reported `execution_time_ms` and `queue_time_ms`, and settled USD `calculated_cost`.

Row counts matched the January 2026 DuckDB Local and BigQuery runs on every successful comparable query that reached its outer `LIMIT`. Queries whose outputs stayed below their cap or had no outer `LIMIT` returned more rows because the live Ceta Research dataset includes 11 additional months of 2026 market data (for example, `Q52` with `LIMIT 10000` grew from 1,932 rows on DuckDB Local and 1,920 on BigQuery to 2,299; `Q01` returned 1,757 rows vs 1,521 in January 2026; `Q17`'s self-join grew from 5.30M to 11.25M rows).

## Reproduce the results

Run these commands from the repository root with Python 3.11+. Both scripts use the standard library and read the published CSVs in `results/`. You don't need credentials, a copy of the Parquet data or a cloud account.

```bash
python3 scripts/analyze_all_results.py
python3 scripts/consolidate_results.py
```

The scripts print Markdown tables and save two JSON reports in `scripts/content/`. Rerunning them replaces the reports and leaves the CSVs untouched.

- `analysis_summary.json` covers Q01 to Q42. The comparison uses DuckDB's `small` configuration and the cloud and hosted API defaults.
- `consolidated_summary.json` contains the figures behind [Results Summary](#results-summary) and [Hosted API Timing Breakdown](#hosted-api-timing-breakdown-ceta-research-api). On a fresh clone, `consolidate_results.py` prints both tables, with Results Summary as its last table. DuckDB pools all four recorded configurations for Q01 to Q42. BigQuery, Athena, and Ceta Research API also include successful wide scans. The two DuckDB wide scan files are separate from this comparison.

The cloud and hosted API runners save new files in `results/` by default. For each cloud or hosted platform, consolidation uses the most recently modified wide scan CSV across `results/` and the older `scripts/results/` folder. New wide scans can change the last table. Both reports always use the published core filenames.

Warm medians exclude cold starts. Cloud and hosted API cost per query and data scanned include cold starts. Both reports exclude failed runs.

Run the offline checks with `python3 -m unittest discover -s tests`.

## Dataset

- **Size:** ~20GB
- **Format:** Parquet, ZSTD compressed
- **Partitioning:** None
- **Sort order:** `(symbol, dateEpoch)` for time-series tables

**Tables:**
```
stock_eod          → tick_data/eod/*                 (sorted: symbol, dateEpoch)
financial_ratios   → statements/financial_ratios/*   (sorted: symbol, period, dateEpoch)
income_statement   → statements/income_statement/*   (sorted: symbol, period, dateEpoch)
balance_sheet      → statements/balance_sheet/*      (sorted: symbol, period, dateEpoch)
profile            → company/profile/*               (sorted: symbol)
sp500_constituent  → indices/sp500_constituent/*     (sorted: symbol)
```

**Locations:**

| Platform | Data Location | Compute Location |
|----------|---------------|------------------|
| BigQuery | europe-west1 (Belgium) | europe-west1 |
| Athena | S3 eu-west-1 (Ireland) | eu-west-1 |
| DuckDB + R2 | Cloudflare R2 (EU) | Lauterbourg, FR |
| DuckDB Local | Local SSD | Lauterbourg, FR |

**DuckDB configurations:**
- Minimal: 1 thread, 2GB RAM, 5GB temp (disk-spill)
- Small: 4 threads, 8GB RAM, 10GB temp (disk-spill)
- Medium: 8 threads, 16GB RAM, 20GB temp (disk-spill)
- Large: 16 threads, 32GB RAM, 50GB temp (disk-spill)
- XL: 32 threads, 64GB RAM, 100GB temp (disk-spill)

## Queries

57 queries across categories:
- Table scans
- Aggregations
- Window functions
- Joins
- Wide scans (SELECT *)

See `scripts/queries.py` for the core queries and `scripts/queries_wide_scan.py` for the wide scans.

## Structure

```
benchmark-duckdb-athena-bigquery/
├── .gitignore
├── CLAUDE.md
├── README.md
├── tests/
│   ├── test_ceta_api_benchmark.py    # Offline Ceta Research API runner tests
│   └── test_reproduction.py          # Offline checks
├── scripts/
│   ├── queries.py                    # Core query definitions (Q01-Q42)
│   ├── queries_platform.py           # Platform-specific SQL overrides
│   ├── queries_wide_scan.py          # Wide scan queries (Q43-Q57)
│   ├── run_ceta_api_benchmark.py     # Ceta Research hosted SQL API runner
│   ├── run_duckdb_local_benchmark.py # DuckDB local SSD runner
│   ├── run_duckdb_r2_benchmark.py    # DuckDB + Cloudflare R2 runner
│   ├── run_duckdb_wide_scan_benchmark.py  # DuckDB wide scans on local SSD or R2
│   ├── r2_config.py                 # Shared R2 settings
│   ├── run_cloud_benchmark.py        # BigQuery & Athena runner
│   ├── run_wide_scan_benchmark.py    # Wide scan benchmark runner
│   ├── analyze_all_results.py        # Result analysis script
│   ├── consolidate_results.py        # Combine all results
│   ├── report_metrics.py             # Shared cost, slot-ms, and hosted timing helpers
│   ├── result_files.py               # Published inputs and report paths
│   ├── setup_athena.sql              # Athena table DDL
│   └── setup_bigquery.sql            # BigQuery table DDL
└── results/
    ├── duckdb_local_benchmark_20260125_162021.csv  # 672 runs
    ├── duckdb_r2_benchmark_20260125_181354.csv     # 672 runs
    ├── cloud_benchmark_20260125_205503.csv         # 168 BigQuery runs
    ├── athena_benchmark_20260126_complete.csv      # 168 Athena runs
    ├── ceta_api_benchmark_20261230_161206.csv      # 164 successful runs of 168
    ├── wide_scan_bigquery_20260126_110850.csv      # 40 successful runs of 60
    ├── wide_scan_athena_20260126_111401.csv        # 44 successful runs of 60
    ├── wide_scan_ceta_api_20261230_163653.csv      # 60 Ceta Research API runs
    ├── wide_scan_duckdb_local_20260127_013412.csv  # 240 runs
    └── wide_scan_duckdb_r2_20260127_141329.csv     # 150 runs
```

## Running the Benchmarks

### Prerequisites

```bash
pip install duckdb google-cloud-bigquery boto3
```

### DuckDB Local

```bash
python scripts/run_duckdb_local_benchmark.py
```

### DuckDB + R2

You can run `python3 scripts/run_duckdb_r2_benchmark.py --help` without credentials. For an R2 benchmark, set all four variables before running the script. The DuckDB wide scan runner requires the same settings for `--backend r2` and `--backend both`.

```bash
export R2_ENDPOINT=your-account-id.r2.cloudflarestorage.com
export R2_ACCESS_KEY_ID=...
export R2_SECRET_ACCESS_KEY=...
export R2_BUCKET=your-bucket-name

python scripts/run_duckdb_r2_benchmark.py
```

### BigQuery

Requires GCP credentials and table setup:
```bash
export GOOGLE_APPLICATION_CREDENTIALS=/path/to/credentials.json

# Create tables (one-time setup)
# Run SQL from scripts/setup_bigquery.sql in BigQuery console

python scripts/run_cloud_benchmark.py --platform bigquery
```

### Athena

Requires AWS credentials and table setup:
```bash
export AWS_ACCESS_KEY_ID=...
export AWS_SECRET_ACCESS_KEY=...
export AWS_DEFAULT_REGION=eu-west-1

# Create tables (one-time setup)
# Run SQL from scripts/setup_athena.sql in Athena console

python scripts/run_cloud_benchmark.py --platform athena
```

### Ceta Research API

Uses only the Python standard library. You can run `--help` and `--dry-run` without credentials. Set `CR_API_KEY` before running live queries:

```bash
export CR_API_KEY=your_api_key

# Run core (Q01-Q42) and wide scan (Q43-Q57) suites
python3 scripts/run_ceta_api_benchmark.py --suite all --runs 3

# Optional resource override for heavy multi-year window scans (e.g. Q35)
python3 scripts/run_ceta_api_benchmark.py --queries Q35 --memory-mb 8192 --threads 4
```

## Known Limitations

- **BigQuery wide scan queries:** Some wide scan queries (Q43+) reference columns not present in the BigQuery schema (e.g., `changePercent`). These queries error on BigQuery but run on Athena.
- **DuckDB + R2 cold start:** First query takes 20-30 seconds due to Parquet metadata fetching over the network.
- **Ceta Research API default memory limit on Q35:** Under the API's default worker resource allocation, Q35 (50-day and 200-day rolling SMAs over all symbols since 2022) hits `MEMORY_LIMIT_EXCEEDED` on the live December 2026 dataset. Passing `--memory-mb 8192 --threads 4` completes Q35 in ~15.6 seconds (100 rows).
- **Dataset growth between runs:** The DuckDB, BigQuery, and Athena numbers come from the January 2026 snapshot, while the Ceta Research API rerun ran on 2026-12-30 UTC against the continuously updated hosted tables (~11 additional months of 2026 EOD data).

## Storage Costs

| Provider | Storage ($/GB/mo) | Egress ($/GB) |
|----------|-------------------|---------------|
| AWS S3 | $0.023 | $0.09 |
| Google GCS | $0.020 | $0.12 |
| Cloudflare R2 | $0.015 | $0.00 |

R2 is 35% cheaper than S3 with zero egress fees.

## License

MIT

---

*Baseline benchmark: January 2026. Ceta Research API rerun: December 2026.*
