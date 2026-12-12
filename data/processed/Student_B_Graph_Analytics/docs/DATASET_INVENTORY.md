# Dataset Inventory

**Evidence cut-off:** 5 December 2026. Counts and schemas below are reported in Student A's work log unless otherwise marked. The original source code and prepared Parquet files were not attached to the handover archive, so treat these as recorded results until verified locally.

## L1 — SCGRec training interactions

- Source directory: `data/external/scgrec/steam_data`
- Main source files: `train_game.txt`, `train_time.txt`, `users.txt`; held-out files in `valid_data/` and `test_data/`.
- Prepared data: `data/processed/scgrec_l1_train_parquet`
- Schema: `user_id string`, `app_id integer`, `play_time long nullable`.
- 95,208,806 training interactions; 3,908,744 distinct users; 2,675 distinct games.
- Zero duplicate user-game pairs, zero invalid IDs and zero negative playtimes.
- 34,217,745 missing playtimes; 4,070,762 zero playtimes.
- `train_time.txt` records playtime, not calendar timestamps. Missing value is `\N`; zero is valid.
- `user_game.txt` has 95,441,434 records and was deliberately not used for training because it could introduce held-out leakage.

SCGRec repository: https://github.com/YangLiangwei/SCGRec. The work log records the Google Drive data location but does not establish a clear dataset licence. Verify reuse/redistribution terms with the authors or original source before redistributing the raw data.

## L2 — SCGRec game metadata

- Source files: `App_ID_Info.txt`, `Games_Genres.txt`, `Games_Publishers.txt`.
- Prepared data: `data/processed/scgrec_l2_game_metadata_parquet`
- Schema: `app_id integer`, `name string`, `type string`, `price double`, `release_date timestamp`, `metadata_attr_1/2/3 string`, `genres array<string>`, `publishers array<string>`.
- 2,238 distinct AppIDs; no missing game names.
- 229 games without genres; 32 games without publishers.
- No invalid parsed release dates. Minimum is 1970-01-01 and may be a placeholder; do not interpret it as a verified launch date.
- Meanings of `metadata_attr_1/2/3` were not established.
- Publisher strings can contain commas; work-log diagnostics reported 5,431 unique such strings affecting 6,881 games. Do not naively split on commas.

The recorded source manifest does not confirm the SCGRec data licence. Verify before sharing data beyond the project.

## L3 — Mendeley Steam reviews, 2020–2024

- Title: *Steam Games Metadata and Player Reviews (2020–2024), Version 2*.
- Author: Hisham Abdelqader.
- DOI: `10.17632/jxy85cr3th.2`.
- URL: https://data.mendeley.com/datasets/jxy85cr3th/2.
- Licence recorded as CC BY 4.0 in the work log; recheck dataset page and version-specific terms before redistribution.
- Raw archive: `Game Reviews.zip`, `games.json`, and 23,107 CSV review files.
- Prepared Parquet: `data/processed/steam_reviews_2020_2024_parquet`.
- Raw rows: 31,832,390; retained 2020–2024 rows: 31,119,047; outside period: 713,343.
- 23,107 AppIDs; null review text rows: 137,194.
- Recommended: 25,718,173; Not Recommended: 5,400,874.
- Schema: `AppID integer`, `user string`, `playtime string`, `post_date string`, `review_date date`, `helpfulness string`, `review string`, `recommend string`, `early_access_review string`, `year integer`.
- `user` is a username string; it is not the SCGRec numeric user ID.
- Review period: January 2020 to December 2024. There are no 2025 review records in this prepared dataset.

### L3 monthly aggregates

- Prepared data: `data/processed/steam_reviews_l3_monthly_metrics_parquet`.
- Schema: `app_id integer`, `period string`, `positive_count long`, `negative_count long`, `total_reviews long`, `positive_review_share double`, `controversy double`.
- 492,393 monthly aggregates; 23,107 games; coverage 2020-01 through 2024-12.
- Positive plus negative counts equal total reviews.
- `controversy` is NULL throughout pending formula review and team approval.

## AppID matching

| Pair | Shared | A only | B only |
|---|---:|---:|---:|
| L1 vs L2 | 2,238 | 437 | 0 |
| L1 vs L3 | 2 | 2,673 | 23,105 |
| L2 vs L3 | 2 | 2,236 | 23,105 |
| Three-way | 2 | — | — |

L2 is a subset of L1 by AppID. L3 is largely separate. Do not force a broad join or use the two shared games to claim a meaningful broad controversy-aware recommendation experiment.

## Train/validation/test split checks

| Split | Interactions | Users | Distinct games |
|---|---:|---:|---:|
| Train | 95,208,806 | 3,908,744 | 2,675 |
| Validation | 116,314 | 50,000 | 2,110 |
| Test | 116,314 | 50,000 | 2,115 |

The recorded audit found no train/validation user-game overlap, one train/test overlap (excluded from evaluation, raw files unchanged) and no validation/test overlap. The raw split files were parsed by the evaluation scripts; the work log does not report materialized validation/test Parquet files.

## Student A shared-audience relationship output

- Path: `data/processed/shared_audience_baseline_v1/top_shared_audience_game_pairs_parquet`.
- Work-log report: 125,062 directed relationships retained; at most 50 related games per source game.
- Built from a deterministic sample of 100,302 users and 2,436,484 sampled interactions.
- Exact Parquet column names/types are not present in the work log and the output files were not included in the archive. Inspect the live schema before configuring Student B's scripts.

## FronkonGames catalogue (separate source)

The local work-log inspection reports 125,855 rows and 125,855 unique AppIDs, with no missing IDs, duplicate IDs or missing release dates. Its URL and licence were not confirmed in the source manifest at the time of the work log. The current web-hosted dataset snapshots may differ in row counts from the local copy; pin the exact repository/dataset revision and record a SHA-256 checksum before using or citing it. Do not conflate it with L2 or Mendeley's `games.json`.

## Provenance rules

- Retain source URLs, access dates, versions, licence text and SHA-256 values.
- Do not redistribute raw data unless terms permit it.
- Make separate records for SCGRec, Mendeley and FronkonGames. One source's licence does not cover another.
- Report data version and local checksums to make changing catalogue snapshots reproducible.
