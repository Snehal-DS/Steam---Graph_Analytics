# Student B publication figures

Publication-ready, light-theme figures generated from the saved Student B graph exports, analytics outputs, and final recommendation evaluation evidence. Each figure is supplied as a 320 dpi PNG and as SVG and PDF vector files. The graph panels use the complete exported vertex and edge collections; they are not the interactive app's 150-node overview.

## Figure index and suggested IEEE captions

| Figure | Files | Suggested caption |
|---|---|---|
| A | `FigA_Behavioral_Directed_Graph.{png,svg,pdf}` | **Directed shared-audience graph.** The complete directed export contains 2,527 game vertices and 125,062 edges. Node size is proportional to saved PageRank. All edges are drawn; arrowheads are sampled only to make direction visible at print scale. Positions come from a seeded force-directed layout of the undirected projection and do not alter the directed graph. |
| B | `FigB_Reciprocal_Behavioral_Graph.{png,svg,pdf}` | **Reciprocal behavioral graph.** The complete export contains 2,527 vertices and 199,926 directed edges. Synthesized reverse edges (74,864) are dashed plum; original directed edges are muted slate. Arrowheads are sampled for legibility. Node size uses saved PageRank. |
| C | `FigC_Metadata_Graph.{png,svg,pdf}` | **Steam metadata graph.** The full graph has 2,940 vertices (2,238 games, 22 genres, 680 publishers) and 6,185 directed relationships (3,842 `has_genre`; 2,343 `published_by`). Shape and colour identify vertex types; edge colour identifies relation type. |
| D | `FigD_Community_Size_Distributions.{png,svg,pdf}` | **Saved label-propagation community sizes.** Ranked community sizes are computed from saved memberships for the directed graph (29 communities) and reciprocal graph (17 communities). The vertical axis is logarithmic; numeric community labels are algorithmic IDs without semantic names. |
| E | `FigE_In_Degree_Skew.{png,svg,pdf}` | **In-degree complementary cumulative distributions.** Curves show the fraction of stored, non-null vertex rows with in-degree at least *k* for directed and reciprocal graphs. The directed source has 2,490 saved non-null values; the reciprocal source has 2,527. Missing directed values are not imputed as zero. |
| F | `FigF_PageRank_Rank_Size.{png,svg,pdf}` | **Directed behavioral graph PageRank rank-size distribution.** All 2,527 saved unweighted GraphFrames PageRank scores are sorted in descending order. PageRank is a topology-based global importance score, not personalized or weighted PageRank. |
| G | `FigG_Baseline_vs_Probabilistic_Test_Metrics.{png,svg,pdf}` | **Held-out recommendation metrics.** Shared-audience baseline and probabilistic model (selected validation alpha, 0.6) are compared on the same 50,000-user test population for Precision, Recall, and NDCG at cutoffs 10 and 20. Values are descriptive; no confidence intervals or significance test are available. |
| H | `FigH_NDCG_Test_Comparison.{png,svg,pdf}` | **NDCG on the common held-out test population.** Baseline and probabilistic model (alpha 0.6) are compared at ranks 10 and 20 for the same 50,000 users; alpha was selected using validation only. |
| I | `FigI_Test_Metric_Improvement_Summary.{png,svg,pdf}` | **Descriptive test-metric change over the shared-audience baseline.** Absolute changes are expressed in percentage points and relative changes as percentages for all six metrics on the common held-out population. No uncertainty or significance estimate is available. |

## Reproduction

From the repository root, run:

```powershell
python data/processed/Student_B_Graph_Analytics/reports/final_submission_evidence/graph_visualizations/publication_figures/generate_publication_figures.py
```

The script validates source counts and evaluation values before rendering. It uses Python, NetworkX, NumPy, and Matplotlib; it does not start Spark or run model training/evaluation. Re-running it refreshes only the figure files in this directory.

## Style and use

Figures use an off-white `#F7F8FA` background and a consistent blue (`#5078A8`), burgundy (`#A13D50`), plum (`#796582`), and grey (`#AAB2BF`) palette with charcoal text. PNG files are 320 dpi. SVG/PDF are preferred for paper layout where supported. Captions and interpretation limits are in `FIGURE_DATA_MAPPING.md`.
