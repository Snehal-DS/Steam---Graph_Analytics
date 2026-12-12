# Steam Graph Analytics — Large-Scale Game Recommendation with Apache Spark & GraphFrames

An end-to-end **Advanced Big Data Tools (Track 2)** research and engineering project investigating whether combining **shared-audience behavioral graph signals** with **game-metadata context** improves top-*K* Steam game recommendations over a behavioral baseline. Built with **Apache Spark (PySpark)**, **Spark SQL**, **GraphFrames**, and a zero-dependency **HTML5 Canvas interactive graph explorer**, the pipeline processes **95.2 million** user–game interactions, constructs three distinct graph representations, analyzes graph topology and communities, and evaluates a validation-selected probabilistic recommender (`α = 0.6`) on a **50,000-user** held-out test set.

---

## Table of Contents

1. [Research Motivation and Problem](#research-motivation-and-problem)
2. [Research Approach and Methodology](#research-approach-and-methodology)
3. [Dataset Documentation](#dataset-documentation)
4. [Technical Architecture and Technologies](#technical-architecture-and-technologies)
5. [Graph Construction and Analytics](#graph-construction-and-analytics)
6. [Recommendation Methodology](#recommendation-methodology)
7. [Experimental Results](#experimental-results)
8. [Interactive Graph Exploration](#interactive-graph-exploration)
9. [Repository Structure](#repository-structure)
10. [Installation and Reproduction Guide](#installation-and-reproduction-guide)
11. [Team Contributions](#team-contributions)
12. [Research Limitations and Important Decisions](#research-limitations-and-important-decisions)
13. [Future Work](#future-work)
14. [References and Acknowledgements](#references-and-acknowledgements)

---

## Research Motivation and Problem

Conventional popularity-based game recommenders surface globally popular titles regardless of a player's specific play history, leading to poor personalization and limited discovery of niche titles. Conversely, **shared-audience behavioral graphs** capture co-play relationships between games—revealing which titles share overlapping player bases—while **graph analytics** (in-degree, PageRank, and Label Propagation) uncover structural hubs, asymmetric versus reciprocal connectivity, and community structure.

However, relying solely on behavioral co-play pairs can miss cold-start or sparser games that share strong **metadata context** (such as genres and publishers).

- **Research Gap:** Whether integrating typed game-metadata context with a shared-audience behavioral signal improves top-*K* ranking quality on held-out user interactions without introducing data leakage.
- **Central Research Question:** *Does a probabilistic recommender combining a shared-audience behavioral signal with a metadata-context signal outperform a pure shared-audience baseline on held-out Steam user–game interactions?*
- **Intended Contribution:** A reproducible, leakage-checked Spark + GraphFrames pipeline that builds directed, reciprocal, and metadata graphs, computes structural graph analytics, fits and validates a probabilistic ranking model (`α = 0.6`), and provides an interactive browser-based graph explorer.

---

## Research Approach and Methodology

The project follows a 10-stage workflow from raw data preparation to interactive exploration:

1. **Dataset Acquisition & Preparation:** Ingest SCGRec interaction histories (L1) and game metadata (L2) into validated Parquet tables; inspect Mendeley Steam reviews (L3) for temporal/AppID alignment.
2. **Spark DataFrame Processing:** Compute interaction, user, and game summaries using PySpark DataFrames.
3. **Spark SQL Analysis:** Cross-validate DataFrame aggregations against Spark SQL queries (confirming zero row differences and exact Top-20 agreement).
4. **Graph Construction:** Build three GraphFrames representations: directed behavioral, reciprocal behavioral, and typed metadata.
5. **GraphFrames Analytics:** Compute in-degree, out-degree, weighted out-degree, unweighted PageRank, and Label Propagation Algorithm (LPA) communities.
6. **Shared-Audience Baseline:** Construct an Equation-1-inspired behavioral baseline on a deterministic 100,302-user sample.
7. **Metadata-Context Integration:** Derive genre and publisher context similarity features from L2 metadata.
8. **Probabilistic Recommendation:** Fit a regularized logistic-style ranking model `sigmoid(β₀ + βB·log(1+B_uj) + α·C_uj)` across an 11-value `α` grid.
9. **Model Evaluation:** Select `α = 0.6` via validation NDCG@20 and evaluate the frozen model on 50,000 held-out test users.
10. **Interactive Visualization & Interpretation:** Export verified graph subsets and full compressed JSONs for local browser exploration and publication-quality figures.

```mermaid
flowchart LR
    L1["L1 Interactions<br/>(95.2M rows)"] --> Prep["Spark DataFrames<br/>& Spark SQL"]
    L2["L2 Game Metadata<br/>(2,238 games)"] --> Prep
    Prep --> Base["Shared-Audience<br/>Baseline (100,302 users)"]
    Base --> BG["Behavioral Graphs<br/>(Directed & Reciprocal)"]
    L2 --> MG["Metadata Graph<br/>(Games, Genres, Publishers)"]
    BG --> GF["GraphFrames Analytics<br/>(Degree, PageRank, LPA)"]
    MG --> GF
    Base --> Prob["Probabilistic Recommender<br/>(Validation α = 0.6)"]
    L2 --> Prob
    Prob --> Eval["Held-Out Test Evaluation<br/>(50,000 users, 6 metrics)"]
    GF --> Vis["Publication Figures &<br/>Interactive Web Explorer"]
    Eval --> Vis
```

---

## Dataset Documentation

| Dataset | Source | Scale | Key Fields | Role in Pipeline |
|---|---|---|---|---|
| **L1 (Interactions)** | SCGRec training interactions | 95,208,806 rows; 3,908,744 users; 2,675 games | `user_id: string`, `app_id: int`, `play_time: long` | Behavioral co-play signal, baseline, training, validation, and test splits |
| **L2 (Metadata)** | SCGRec game metadata | 2,238 games; 22 genres; 680 publishers | `app_id`, `name`, `genres[]`, `publishers[]` | Metadata graph construction and context similarity (`C_uj`) |
| **L3 (Reviews)** | Mendeley Steam Reviews (2020–2024) | Monthly aggregates | `app_id`, monthly review counts | Inspected for controversy features; **excluded** from final recommender |

### Data Preparation & Compatibility Constraints
- **No `user_game.txt` leakage:** L1 preparation deliberately avoids `user_game.txt` for training to prevent held-out test leakage.
- **Playtime semantics:** `play_time` is cumulative playtime, not a calendar timestamp; missing playtime and zero playtime are preserved distinctly.
- **Publisher arrays:** Publisher fields are consumed as arrays without comma-splitting.
- **L3 Controversy Exclusion:** Cross-dataset inspection revealed only **2 overlapping AppIDs** between L3 reviews and L1/L2, non-matching user IDs, and no calendar timestamps in L1. Consequently, controversy features were excluded from the final recommender.

---

## Technical Architecture and Technologies

- **Python 3.13.7:** Core scripting language for data preparation, Spark jobs, model fitting, and figure generation.
- **Apache Spark 4.2.0 (PySpark):** Distributed-style DataFrame processing, joins, negative sampling, and Parquet I/O executed in local mode (`local[2]`, 4 GB driver memory, 8 shuffle partitions, Adaptive Query Execution enabled).
- **Spark SQL:** Declarative SQL queries used to validate DataFrame aggregations and Top-20 popularity rankings.
- **GraphFrames 0.12.3 (Scala 2.13 / Java 17):** Graph abstraction over Spark DataFrames for vertex/edge validation, degree centrality, unweighted PageRank, and Label Propagation (LPA).
- **Apache Parquet:** Columnar storage format for L1/L2 tables, graph vertex/edge tables, and analytics outputs.
- **HTML5 Canvas & Vanilla JavaScript:** Zero-dependency browser-based interactive graph explorer using `Fetch`, `Canvas 2D`, and `DecompressionStream('gzip')`.

---

## Graph Construction and Analytics

Three distinct graph views are constructed and analyzed with GraphFrames:

| Graph | Vertices | Edges | Composition & Notes |
|---|---:|---:|---|
| **Directed Behavioural** | 2,527 | 125,062 | Game-to-game top-50 shared-audience pairs; 2,490 vertices have nonzero in-degree (median 38, max 301). |
| **Reciprocal Behavioural** | 2,527 | 199,926 | Adds 74,864 explicitly flagged synthesized reverse edges (`is_reverse_synthesized=true`); median in-degree 70, max 301. |
| **Metadata** | 2,940 | 6,185 | 2,238 games, 22 genres, 680 publishers; 3,842 `has_genre` and 2,343 `published_by` edges. |

- **In-Degree & Out-Degree:** Measure incoming and outgoing connectivity. In the directed behavioral graph, 37 games have zero in-degree; in the reciprocal graph, all 2,527 games have positive in-degree (min 5).
- **PageRank:** Computed as **unweighted, topology-based** PageRank (reset probability `0.15`, `10` iterations). It is not weighted or personalized PageRank.
- **Label Propagation (LPA):** Run for up to `5` iterations, yielding **29** communities in the directed behavioral graph, **17** in the reciprocal behavioral graph, and **66** in the metadata graph. LPA labels are opaque algorithmic IDs, not semantic genres.

> **Note on Figures vs. Full Graphs:** Publication figures and the interactive explorer's initial 150-vertex views display deterministic induced subgraphs or rank-size distributions; full graph counts are always reported from the complete Parquet tables.

| Directed Behavioral Graph | Reciprocal Behavioral Graph | Metadata Graph |
|---|---|---|
| ![Directed Behavioral Graph](data/processed/Student_B_Graph_Analytics/reports/final_submission_evidence/graph_visualizations/publication_figures/FigA_Behavioral_Directed_Graph.png) | ![Reciprocal Behavioral Graph](data/processed/Student_B_Graph_Analytics/reports/final_submission_evidence/graph_visualizations/publication_figures/FigB_Reciprocal_Behavioral_Graph.png) | ![Metadata Graph](data/processed/Student_B_Graph_Analytics/reports/final_submission_evidence/graph_visualizations/publication_figures/FigC_Metadata_Graph.png) |

| Community Size Distributions | In-Degree Skew | PageRank Rank-Size |
|---|---|---|
| ![Community Sizes](data/processed/Student_B_Graph_Analytics/reports/final_submission_evidence/graph_visualizations/publication_figures/FigD_Community_Size_Distributions.png) | ![In-Degree Skew](data/processed/Student_B_Graph_Analytics/reports/final_submission_evidence/graph_visualizations/publication_figures/FigE_In_Degree_Skew.png) | ![PageRank Rank-Size](data/processed/Student_B_Graph_Analytics/reports/final_submission_evidence/graph_visualizations/publication_figures/FigF_PageRank_Rank_Size.png) |

---

## Recommendation Methodology

### Shared-Audience Baseline
Built on a deterministic 100,302-user sample (`pmod(xxhash64(user_id), 39) == 0`, 2,436,484 interactions), the shared-audience weight between games $i$ and $j$ is:

$$w_{ij} = \frac{|U_i \cap U_j|}{|U_i| + |U_j|}$$

For each user, the baseline sums $w_{ij}$ over their known L1 history (retaining at most 50 destinations per source game) and filters out already-seen games.

### Final Probabilistic Recommender (`α = 0.6`)
The final model combines the behavioral signal $B_{uj}$ with the L2 metadata-context similarity $C_{uj}$:

$$P(y_{uj} = 1) = \sigma(\beta_0 + \beta_B \cdot \log(1 + B_{uj}) + \alpha \cdot C_{uj})$$

- **$B_{uj}$:** Aggregated shared-audience behavioral score from the user's known history.
- **$C_{uj}$:** Typed genre/publisher metadata-context similarity between candidate $j$ and the user's history.
- **Model Fitting & Selection:** Fitted on a **25,000-user** deterministic training cohort (zero overlap with graph-builder users; 562,817 positive and 2,161,549 sampled negative examples, seed `20261211`) with L2 regularization on $\beta_B$ only ($\beta_B \ge 10^{-6}$). Across an 11-value grid ($\alpha \in [0.0, 1.0]$), **$\alpha = 0.6$** maximized validation mean NDCG@20 (`0.494268`), with $\beta_0 = -2.677377$ and $\beta_B = 1.576687$.

> **Distinction from Stage A:** An earlier Stage A additive experiment used `α = 0.9`. That earlier experiment is **not** the final model; all final results below come from the frozen `α = 0.6` probabilistic model evaluated via test-only recovery.

---

## Experimental Results

Evaluated on the **same 50,000-user held-out test population** (116,313 relevance pairs after excluding 1 documented overlap pair; **92.76%** candidate coverage), the validation-selected probabilistic model (`α = 0.6`) outperformed the shared-audience baseline on all six reported metrics:

| Metric | Baseline | Probabilistic Model (`α = 0.6`) | Absolute Change | Relative Change |
|---|---:|---:|---:|---:|
| **Precision@10** | 0.086778 | **0.093144** | +0.006366 | +7.34% |
| **Recall@10** | 0.580640 | **0.592205** | +0.011565 | +1.99% |
| **NDCG@10** | 0.459381 | **0.470993** | +0.011612 | +2.53% |
| **Precision@20** | 0.054078 | **0.057533** | +0.003455 | +6.39% |
| **Recall@20** | 0.657019 | **0.674043** | +0.017024 | +2.59% |
| **NDCG@20** | 0.481754 | **0.494275** | +0.012521 | +2.60% |

These results show consistent descriptive improvements across precision, recall, and ranking quality (NDCG) at both $K=10$ and $K=20$. No bootstrap confidence intervals or statistical significance tests were computed, so causal proof is not claimed.

### Repeated Test-Recovery Runtime

Three successful test-only recovery runs were performed using the frozen probabilistic model (`alpha = 0.6`). Training and validation were not rerun.

| Run | Runtime (seconds) |
|---|---:|
| Run 1 | 351.833 |
| Run 2 | 353.140 |
| Run 3 | 357.214 |
| **Median** | **353.140** |

The median runtime was **353.140 seconds (5 minutes 53.14 seconds)**. This measures test-only recovery, not the full training pipeline.

| Six-Metric Comparison | NDCG@10 & NDCG@20 | Metric Improvement Summary |
|---|---|---|
| ![Baseline vs Probabilistic](data/processed/Student_B_Graph_Analytics/reports/final_submission_evidence/graph_visualizations/publication_figures/FigG_Baseline_vs_Probabilistic_Test_Metrics.png) | ![NDCG Comparison](data/processed/Student_B_Graph_Analytics/reports/final_submission_evidence/graph_visualizations/publication_figures/FigH_NDCG_Test_Comparison.png) | ![Improvement Summary](data/processed/Student_B_Graph_Analytics/reports/final_submission_evidence/graph_visualizations/publication_figures/FigI_Test_Metric_Improvement_Summary.png) |

---

## Interactive Graph Exploration

The **Student B Steam Graph Explorer** is a local, browser-based Canvas 2D application that visualizes the saved graph exports without requiring Spark or a backend server:

- **Switch Graph Views:** Toggle between Directed Behavioral, Reciprocal Behavioral (with dashed plum synthesized reverse edges), and Metadata graphs.
- **Search & Inspect:** Search by vertex ID, game name, or AppID; inspect centrality, community labels, and direct neighbors; expand neighborhoods (`+1 hop`).
- **Community & Layout Controls:** Filter by saved LPA community, adjust edge density, switch between force/radial/grid layouts, and enter **Presentation Mode**.
- **Saved Recommendation Examples:** Inspect 5 saved test-recovery recommendation examples (anonymized, without user IDs).

*Note: The explorer visualizes saved JSON exports and does not dynamically train models or recalculate recommendations.*

![Interactive Graph Explorer](data/processed/Student_B_Graph_Analytics/reports/final_submission_evidence/graph_visualizations/interactive/visual_qa_2026_12_12/student_b_graph_ui_1920x1080.png)

### Launching Locally
From `data/processed/Student_B_Graph_Analytics/reports/final_submission_evidence/graph_visualizations/`:

```powershell
python -m http.server 8766 --bind 127.0.0.1
```

Then open `http://127.0.0.1:8766/interactive/` in Chrome or Edge.

---

## Repository Structure

```text
Steam - Graph_Analytics/
├── README.md                                          # Project documentation (this file)
├── docs/
│   └── README_REVIEW_CHECKLIST.md                     # Documentation verification checklist
├── Steam_Graph_Analytics - Data Procss/               # Student A: L1/L2/L3 prep, SQL/DF validation, baselines
│   └── src/
│       ├── prepare_l1_interactions.py
│       ├── prepare_l2_game_metadata.py
│       ├── benchmark_dataframe_vs_sql.py
│       ├── validate_dataframe_vs_sql.py
│       ├── run_popularity_baseline.py
│       └── run_shared_audience_baseline.py
└── data/processed/Student_B_Graph_Analytics/          # Student B: Graphs, GraphFrames, recommender, visuals
    ├── config/
    │   ├── project_config.example.json
    │   └── probabilistic_recommender_v1.json
    ├── src/
    │   ├── build_metadata_graph.py
    │   ├── build_behavioral_graph.py
    │   ├── run_graph_analytics.py
    │   └── run_probabilistic_recommender.py
    └── reports/final_submission_evidence/
        ├── STUDENT_B_FINAL_EVIDENCE_SUMMARY.md        # Authoritative final metrics & graph stats
        ├── PROBABILISTIC_VS_BASELINE_TEST_COMPARISON.csv
        ├── team_logbook/                              # Consolidated team technical logbook (.md & .docx)
        └── graph_visualizations/
            ├── publication_figures/                   # 9 high-res PNG figures + FIGURE_DATA_MAPPING.md
            └── interactive/                           # Browser-based Canvas 2D graph explorer
```

---

## Installation and Reproduction Guide

### Prerequisites
- **OS:** Windows (verified environment)
- **Python:** 3.13.7
- **Java:** Java 17 (required for PySpark 4.2.0 / GraphFrames 0.12.3)
- **Raw Data:** SCGRec interaction/metadata files must be placed in the configured raw data directory to rerun L1/L2 preparation from scratch.

### 1. Exploring Existing Saved Results (No Spark Required)
Inspect the authoritative summary and comparison tables directly:
- `data/processed/Student_B_Graph_Analytics/reports/final_submission_evidence/STUDENT_B_FINAL_EVIDENCE_SUMMARY.md`
- `data/processed/Student_B_Graph_Analytics/reports/final_submission_evidence/PROBABILISTIC_VS_BASELINE_TEST_COMPARISON.csv`

### 2. Running the Interactive Visualization
```powershell
cd data/processed/Student_B_Graph_Analytics/reports/final_submission_evidence/graph_visualizations
python -m http.server 8766 --bind 127.0.0.1
```

### 3. Setting Up the Python Environment (For Spark Scripts)
```powershell
python -m venv .venv_graphframes
.\.venv_graphframes\Scripts\Activate.ps1
pip install pyspark==4.2.0 graphframes-py==0.12.3 matplotlib pandas
```

### 4. Reproducing Data Preparation, Graph Analytics & Recommendation
Copy `data/processed/Student_B_Graph_Analytics/config/project_config.example.json` to `project_config.json` and set your local paths.
- **Data Prep & Baseline (Student A):** Run scripts in `Steam_Graph_Analytics - Data Procss/src/` (`prepare_l1_interactions.py`, `prepare_l2_game_metadata.py`, `run_shared_audience_baseline.py`).
- **Graph Construction & Analytics (Student B):**
  ```powershell
  python data/processed/Student_B_Graph_Analytics/src/build_metadata_graph.py --config <your_config.json>
  python data/processed/Student_B_Graph_Analytics/src/build_behavioral_graph.py --config <your_config.json>
  python data/processed/Student_B_Graph_Analytics/src/run_graph_analytics.py --config <your_config.json>
  ```
- **Probabilistic Recommender (Student B):**
  ```powershell
  python data/processed/Student_B_Graph_Analytics/src/run_probabilistic_recommender.py --config data/processed/Student_B_Graph_Analytics/config/probabilistic_recommender_v1.json
  ```

---

## Team Contributions

- **Student A Workstream:** L1/L2/L3 dataset preparation, Spark DataFrame vs. Spark SQL validation, popularity baseline, and the shared-audience behavioral baseline (`run_shared_audience_baseline.py`).
- **Student B Workstream:** Metadata and behavioral (directed & reciprocal) graph builders, GraphFrames analytics (degree, PageRank, LPA), the probabilistic recommender (`α = 0.6`), publication figures, and the interactive graph explorer.
- **Shared / Integration:** Final evidence consolidation and team technical logbook. *(Note: Formal signed contribution forms were not present in the repository.)*

---

## Research Limitations and Important Decisions

- **Implicit Feedback:** Unobserved interactions are not confirmed negative preferences.
- **Probability Calibration:** Sampled-negative training (`seed=20261211`) means model outputs are conditional ranking scores, not population-calibrated play probabilities.
- **Candidate Coverage:** Test candidate coverage is **92.76%** (107,891 / 116,313 pairs) after seen-game filtering.
- **Controversy Feature Exclusion:** L3 reviews had only 2 overlapping AppIDs with L1/L2 and L1 lacks calendar timestamps, preventing a valid temporally aligned controversy feature.
- **No Sales Regression:** Monthly market-share regression was not performed due to lack of aligned sales data.
- **Statistical & Runtime Caveats:** No confidence intervals or significance tests are established; no valid 3-run median runtime exists for the final recommender; and all runs were executed locally on Windows (`local[2]`), not on an AWS/distributed cluster.

---

## Future Work

- **Temporal Alignment:** Incorporate timestamped interaction logs to evaluate time-aware recommendation and review-controversy signals.
- **Distributed Cluster Benchmarking:** Benchmark the GraphFrames and probabilistic recommender pipeline on a multi-node Spark cluster.
- **Statistical Testing:** Add paired bootstrap confidence intervals over the 50,000-user test split.

---

## References and Acknowledgements

- **SCGRec:** Yang et al., *Proceedings of the ACM Web Conference 2022 (WWW '22)*, DOI: `10.1145/3485447.3512273`.
- **Steam Reviews Dataset:** Mendeley Data, DOI: `10.17632/jxy85cr3th.2`.
- **Frameworks:** Apache Spark 4.2.0, GraphFrames 0.12.3.
