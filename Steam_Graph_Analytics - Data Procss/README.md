# Steam Graph Analytics — Python Source Code Package
Work period documented: December 4–5, 2026

## Contents
This package contains the 17 Python scripts supplied in `src.zip`. The `.py` files are preserved as supplied; they have not been rewritten or silently modified.

## Project layout expected by the scripts
Run the scripts from the project root:
`D:\SparkProjects\SteamGraphAnalytics`

Expected folders include:
- `data/external/scgrec/steam_data/`
- `data/external/steam_reviews_2020_2024/reviews_raw/Game Reviews/`
- `data/processed/`

The package contains source code only. It does not include the datasets, generated Parquet folders, CSV reports, Spark output folders, or the Python virtual environment.

## Script inventory

| Script | Purpose | Main inputs | Main outputs |
|---|---|---|---|
| `inspect_catalogue.py` | Inspect the Steam catalogue source. | Catalogue file(s) under project data folders; inspect the script's path settings. | Console inspection output. |
| `generate_source_checksums.py` | Calculate SHA-256 checksums for source files. | `data/external/` | `data/processed/source_sha256_checksums.csv` |
| `prepare_source_manifest.py` | Create a source manifest describing source files. | Source files and metadata/path settings in the script. | `data/processed/source_manifest.csv` |
| `prepare_l1_interactions.py` | Prepare SCGRec training interactions as Parquet. | `data/external/scgrec/steam_data/` (training game/time files). | `data/processed/scgrec_l1_train_parquet/` |
| `validate_l1_quality.py` | Run L1 data-quality checks. | Prepared L1 interactions. | Console validation output. |
| `prepare_l2_game_metadata.py` | Prepare SCGRec game metadata. | SCGRec metadata text files under `data/external/scgrec/steam_data/`. | `data/processed/scgrec_l2_game_metadata_parquet/` |
| `ingest_steam_reviews.py` | Ingest and standardize the Mendeley Steam review CSV files. | `data/external/steam_reviews_2020_2024/reviews_raw/Game Reviews/` | `data/processed/steam_reviews_2020_2024_parquet/` |
| `validate_steam_reviews_parquet.py` | Validate ingested review Parquet data. | `data/processed/steam_reviews_2020_2024_parquet/` | Console validation output. |
| `prepare_l3_review_aggregates.py` | Aggregate reviews by game and month; calculate positive review share. | `data/processed/steam_reviews_2020_2024_parquet/` | `data/processed/steam_reviews_l3_monthly_metrics_parquet/` |
| `join_reviews_catalogue.py` | Join review data with the separate Steam catalogue. | Review Parquet and catalogue data; check script constants. | `data/processed/steam_reviews_catalogue_matched_parquet/` |
| `match_review_catalogue_appids.py` | Match/check AppIDs between review and catalogue sources. | Review and catalogue sources; check script constants. | See output path in script. |
| `prepare_split_time_coverage_report.py` | Compare split coverage, overlap, and date/time coverage. | L1, L2, L3 prepared data and raw validation/test split files. | `data/processed/split_time_coverage_reports_v2/` |
| `prepare_appid_matching_reports.py` | Create dataset counts, pairwise AppID matching and three-way matching reports. | L1, L2 and L3 Parquet datasets. | `data/processed/appid_matching_reports_v2/` |
| `run_popularity_baseline.py` | Train/evaluate the global popularity baseline. | L1 training Parquet and SCGRec test split. | `data/processed/popularity_baseline_v1/` |
| `run_shared_audience_baseline.py` | Train/evaluate the Equation-1-based shared-audience baseline. | L1 training Parquet and SCGRec test split. | `data/processed/shared_audience_baseline_v1/` |
| `validate_dataframe_vs_sql.py` | Compare Spark DataFrame API and Spark SQL results. | L1 training Parquet. | `data/processed/sql_dataframe_validation_v1/` |
| `benchmark_dataframe_vs_sql.py` | Benchmark DataFrame API and Spark SQL execution time. | L1 training Parquet. | `data/processed/spark_benchmark_v1/` |

## Suggested execution order

The order below reflects the data dependencies. Some scripts are optional catalogue-inspection/join utilities and are not required for the L1/L2 recommendation baseline.

1. `inspect_catalogue.py` — inspect catalogue input, if needed.
2. `generate_source_checksums.py`
3. `prepare_source_manifest.py`
4. `prepare_l1_interactions.py`
5. `validate_l1_quality.py`
6. `prepare_l2_game_metadata.py`
7. `ingest_steam_reviews.py`
8. `validate_steam_reviews_parquet.py`
9. `prepare_l3_review_aggregates.py`
10. `join_reviews_catalogue.py` and/or `match_review_catalogue_appids.py` — separate catalogue workflow; check script input paths first.
11. `prepare_split_time_coverage_report.py`
12. `prepare_appid_matching_reports.py`
13. `run_popularity_baseline.py`
14. `run_shared_audience_baseline.py`
15. `validate_dataframe_vs_sql.py`
16. `benchmark_dataframe_vs_sql.py`

Run each command from the project root, for example:
```powershell
python src\prepare_l1_interactions.py
```

## Environment and execution notes
The project work used Python 3.11.9, PySpark/Spark 4.3.0, Java 17, GraphFrames Python package 0.12.3, and Py4J 0.10.9.9, in a Windows virtual environment. The scripts primarily use Spark SQL/DataFrame APIs. Confirm the installed environment and the exact script configuration before running on another machine.

For the Windows Hadoop native setup used during the work, the PowerShell session was configured with:
```powershell
$env:HADOOP_HOME = "D:\hadoop-3.5.0\hadoop-3.5.0\hadoop-3.5.0"
$env:PATH = "$env:HADOOP_HOME\bin;$env:PATH"
```
This is machine-specific; adjust it to the actual Hadoop binaries location on another computer.

## Important methodological notes
- L1 and L2 share 2,238 AppIDs; L1 has 437 additional IDs not in L2.
- L3 has 23,107 AppIDs and overlaps with L1/L2 on only 2 AppIDs. Treat L3 as a mostly separate review-analysis dataset.
- L3 review usernames are not the same identifier type as SCGRec numeric user IDs; do not join them as if they were the same users.
- The review aggregation script leaves the controversy measure NULL because an approved operational formula was not specified in the study guide.
- The shared-audience implementation is an Equation-1-based baseline inspired by SCGRec, not a complete reproduction of the SCGRec model.
- The benchmark results previously recorded were DataFrame median 2.025 seconds and SQL median 2.079 seconds across three measured runs each; interpret this as essentially similar performance, not a meaningful speed advantage.
- The scripts are supplied source code, not proof that every pipeline can be rerun without the original source datasets and exact environment.

## Reproducibility
Before running a script:
1. Open it and confirm its `BASE`, `INPUT`, `OUTPUT`, and test/validation paths.
2. Confirm required raw inputs exist.
3. Confirm the expected output folder does not already exist if the script uses `mkdir()` without `exist_ok=True`.
4. Activate the project virtual environment.
5. Run from the project root and retain the console output.

## Source integrity
The Python files in `src/` are copied from the user-provided ZIP. A SHA-256 inventory is included as `CODE_SHA256SUMS.csv`.
