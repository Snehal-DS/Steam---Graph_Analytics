# Data Recovery & Pre-Implementation Verification Report

**Date:** 2026-12-06  
**Workspace:** `C:\Naa Code\Code SK SEM 5\Adv Big Data Tools\Steam - Graph_Analytics`  
**Mode:** Data recovery and read-only verification only (no raw archives modified; no final features or outputs altered).

---

## A. Selective Raw Data Recovery (`steam_data.tar.gz`)

- **Source archive (unmodified):** `D:\Btech Rsrcs\Sem 5 SK\Adv Big Data Tools\Project A\Dataset\steam_data.tar.gz` (993,324,407 bytes)
- **Extracted files under `data/external/scgrec/steam_data/`:**
  1. `test_data/test_game.txt` — 1,524,869 bytes
  2. `test_data/test_time.txt` — 1,304,793 bytes
  3. `valid_data/valid_game.txt` — 1,524,700 bytes
  4. `valid_data/valid_time.txt` — 1,304,514 bytes
  5. `App_ID_Info.txt` — 146,253 bytes (2,238 lines)
  6. `app_id.txt` — 16,604 bytes (2,675 lines)
- **Deferred (not extracted):** `train_game.txt`, `train_time.txt`, `user_game.txt`, `friends.txt`, `Groups.txt`, `users.txt`, and `Steam Games Metadata and Player Reviews (2020–2024).zip` (retained as optional standalone monthly controversy experiment).

---

## B. Held-Out Split Integrity & Baseline Match Proof

### 1. Split Quality Verification (`test_data` & `valid_data`)

| Check | Test Split (`test_game.txt` / `test_time.txt`) | Validation Split (`valid_game.txt` / `valid_time.txt`) |
|---|---:|---:|
| User lines | 50,000 | 50,000 |
| Unique `user_id`s | 50,000 | 50,000 |
| Interactions | 116,314 | 116,314 |
| Unique `app_id`s | 2,115 (all 2,115 in L1; 1,855 in L2) | 2,110 (all 2,110 in L1; 1,857 in L2) |
| Duplicate `(user_id, app_id)` pairs | 0 | 0 |
| Game/time array-length or user mismatches | 0 | 0 |
| Invalid/null `user_id` or `app_id` | 0 | 0 |
| Missing playtimes (`\N`) | 42,109 | 42,129 |
| Zero playtimes (`0`) | 4,934 | 4,898 |
| Negative or invalid playtimes | 0 | 0 |

### 2. Cross-Split Overlap with L1 (`scgrec_l1_train_parquet`: 2,675 distinct AppIDs)

- **Train / Test shared users:** 50,000 / 50,000 (all test users have training history in L1)
- **Train / Validation shared users:** 50,000 / 50,000
- **Validation / Test shared users:** 49,999
- **Train / Test shared `(user_id, app_id)` pairs:** **1** — `('76561197973222695', 220)` (matches `run_shared_audience_baseline.py` exclusion filter)
- **Train / Validation shared pairs:** 0
- **Validation / Test shared pairs:** 0

### 3. Proof That `shared_audience_baseline_v1` Used This Exact Split

Comparing `data/processed/shared_audience_baseline_v1/user_recommendations_parquet` (1,000,000 rows) against `test_game.txt` and `scgrec_l1_train_parquet`:

- **Exact 50,000-user set identity:** `set(user_recommendations_parquet.user_id) == set(test_game.txt.user_id)` is **`True`**.
- **Seen-item exclusion verified:** `0` recommended `(user_id, app_id)` pairs appear in those users' L1 training history.
- **Exact metric reproduction** (excluding `('76561197973222695', 220)`):

| K | Recomputed Precision@K | Saved CSV Precision@K | Recomputed Recall@K | Saved CSV Recall@K | Recomputed NDCG@K | Saved CSV NDCG@K |
|---:|---:|---:|---:|---:|---:|---:|
| 10 | 0.0867780000000000 | 0.0867779999999716 | 0.5806404021012115 | 0.5806404021012163 | 0.4593807543018347 | 0.4593807543017853 |
| 20 | 0.0540780000000000 | 0.05407800000000906 | 0.6570189295103336 | 0.6570189295103379 | 0.4817538871818383 | 0.48175388718177115 |

This proves `shared_audience_baseline_v1` was evaluated on this exact held-out `test_game.txt` split.

---

## C. Fronkon AppID Matching, Schema Anomaly & Controversy Coverage Report

**Source inspected:** `D:\Btech Rsrcs\Sem 5 SK\Adv Big Data Tools\Project A\Dataset\Fronkon Dataset.csv` (401,140,503 bytes; 125,855 rows; 125,855 unique AppIDs; parsed release dates `1997-06-30` to `2026-12-01`).

### Critical Schema Anomaly Detected

- The CSV header line has **39** columns because column index 7 is merged as `'DiscountDLC count'` (missing a comma between `Discount` and `DLC count`).
- All **125,855** data rows contain **40** fields (`{40: 125855}`).
- Using a naive CSV header reader (`csv.DictReader` or `spark.read.option("header", True).csv(...)`) shifts every column from index 8 onward by `+1`, causing `User score` (`0`) to be read as `Positive`, and `Positive` to be read as `Negative`.
- **Required parsing rule:** Explicitly supply a **40-column schema** splitting `'DiscountDLC count'` into `Discount` (idx 7) and `DLC count` (idx 8), placing `Positive` at **idx 23** and `Negative` at **idx 24** (verified on AppIDs `10`, `220`, `570`, `730`).

### AppID & Review Coverage Across Project Layers

| Target Set | Total AppIDs | Matched in Fronkon | Valid Reviews (`pos+neg > 0`) | Zero Reviews (`pos+neg == 0`) | One-sided (`pos==0` or `neg==0`) | `< 10` Reviews | `< 30` Reviews | Total Reviews (min / median / max) | Raw Positive Share (min / median / max) |
|---|---:|---:|---:|---:|---:|---:|---:|---|---:|
| L1 Training Games | 2,675 | 1,818 (67.96%) | 1,783 (66.65%) | 35 | 5 | 17 | 70 | 2 / 965 / 8,815,087 | 0.0000 / 0.8118 / 1.0000 |
| L2 Metadata Games | 2,238 | 1,796 (80.25%) | 1,764 (78.82%) | 32 | 5 | 13 | 62 | 2 / 971.5 / 8,815,087 | 0.0000 / 0.8120 / 1.0000 |
| Graph 2 Endpoints | 2,527 | 1,727 (68.34%) | 1,703 (67.39%) | 24 | 5 | 17 | 70 | 2 / 928 / 8,815,087 | 0.0000 / 0.8125 / 1.0000 |
| Held-out Test Games | 2,115 | 1,534 (72.53%) | 1,515 (71.63%) | 19 | 1 | 9 | 38 | 2 / 1,046 / 8,815,087 | 0.0667 / 0.8160 / 1.0000 |
| Validation Games | 2,110 | 1,527 (72.37%) | 1,508 (71.47%) | 19 | 2 | 8 | 37 | 2 / 1,081 / 8,815,087 | 0.0667 / 0.8189 / 1.0000 |

- **Held-out interaction coverage:** **97,745 / 116,314 (84.04%)** of held-out test interactions involve a game with `pos + neg > 0` in Fronkon; **46,158 / 50,000 (92.32%)** of test users have at least one Fronkon-covered target interaction.
- **Static-snapshot limitations to document:**
  1. Fronkon provides cumulative lifetime `Positive`/`Negative` totals as of its catalogue snapshot (release dates span up to `2026-12-01`), not per-month periods $t$.
  2. SCGRec L1/test/valid interactions record `play_time`, not calendar timestamps, so temporal alignment / leakage control between Fronkon review counts and L1 interactions cannot be proven.
  3. 33.35% of L1 games (`892 / 2,675`, including `35` zero-review Fronkon matches and `857` unmatched AppIDs) lack non-zero review counts in Fronkon and must be handled via an explicit fallback/neutral policy (not silently zeroed without disclosure).

### Controversy Formula Verification (`Wan & Sam`, DOI: `10.1057/s41270-024-00359-2`)

- **Controversy expression** (transcribed in `docs/B1_Formula_Audit.md` from the supplied Wan & Sam paper):
  $$C_j = 1 - \tilde{p}_j^{\tilde{p}_j}(1 - \tilde{p}_j)^{1 - \tilde{p}_j} \in [0, 0.5]$$
  *(Note: $p^p(1-p)^{1-p} = 2^{-H(p)}$, so $C_j = 1 - 2^{-H(\tilde{p}_j)}$ is monotonically equivalent to binary Shannon entropy.)*
- **Laplace correction** (confirmed via academic summaries of Wan & Sam, *Journal of Marketing Analytics*):
  $$\tilde{p}_j = \frac{P_j + 1}{P_j + N_j + 2}$$
  This resolves the $0^0$ boundary on the 5 one-sided L1 games and dampens extreme variance on low-count games (`17` games with `<10` reviews).

---

## D. Proposed Directed vs. Reciprocal Behavioral Graph Configurations

Audit of `data/processed/shared_audience_baseline_v1/top_shared_audience_game_pairs_parquet`:
- **Total rows:** 125,062 directed edges; **0** nulls, **0** self-loops, **0** duplicate directed pairs.
- **Unique endpoint AppIDs:** 2,527 (`399` absent from L2's 2,238 games).
- **Symmetry:** Among the 50,198 edges whose reverse `(dst, src)` is also present (25,099 mutual pairs), **0** have differing `co_purchase_score` or `shared_users`.
- **Asymmetry from top-50 pruning:** **74,864** edges lack a reverse edge in the table.
  - Directed `out_degree`: min `5`, median `50.0`, max `50` (2,527 source nodes).
  - Directed `in_degree`: min `1`, median `38.0`, max `301` (2,490 destination nodes).

### Proposed Non-Destructive Variants (preserving all existing outputs)

| Variant | Output Folder | `add_reverse_edges` | Edges | Semantics & Purpose |
|---|---|---|---:|---|
| **Graph 1 (Metadata)** | `data/processed/student_b_graph_analytics/metadata_graph_v1` | N/A (`has_genre`, `published_by`) | L2 game-genre/publisher edges | Interpretable bipartite metadata graph. |
| **Graph 2A (Directed, Original)** | `data/processed/student_b_graph_analytics/behavioral_graph_v1` | `false` | 125,062 | Preserves Student A's exact top-50 directed neighbor graph; `inDegrees` identifies hub games that appear in many other games' top-50 neighborhoods. |
| **Graph 2B (Reciprocal Variant)** | `data/processed/student_b_graph_analytics/behavioral_graph_reciprocal_v1` | `true` | 199,926 (99,963 undirected pairs) | Symmetrizes top-50 edges (`weight` identical in both directions); required by `run_graph_recommendation_extension.py` and symmetric LPA community detection. |

Shared column mapping for `project_config.json`:
- `edge_src`: `"source_app_id"`
- `edge_dst`: `"candidate_app_id"`
- `edge_weight`: `"co_purchase_score"`
- `edge_rank`: `"neighbor_rank"`

---

## E. PySpark & GraphFrames Compatibility Audit (No Installs Performed)

| Component | Installed / Observed | Requirement / Compatibility Status |
|---|---|---|
| Python | `3.13.7` | Active system Python (no local `.venv` found) |
| Java | `OpenJDK 17.0.20.1` | Compatible with Spark 4.x |
| PySpark | `4.2.0` | Installed; bundles **Scala `2.13.18`** (`pyspark/jars/*_2.13-*.jar`) |
| Py4J | `0.10.9.9` | Installed |
| Hadoop Windows native | `C:\hadoop\bin` (`winutils.exe`, `hadoop.dll` present) | Ready |
| `graphframes-py` | **NOT INSTALLED** | **Required:** `python -m pip install "graphframes-py==0.12.3"` |
| GraphFrames JVM JAR | Not yet resolved | **Required Spark config:** `spark.jars.packages = io.graphframes:graphframes-spark4_2.13:0.12.3` (matches Scala 2.13 / Spark 4.x) |
| Execution constraint | Sandbox blocks Py4J local socket (`WinError 10013`) | Spark scripts must run with sandbox bypass (or directly in local PowerShell) |
