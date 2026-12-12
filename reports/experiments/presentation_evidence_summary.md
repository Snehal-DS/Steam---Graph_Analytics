# Presentation Evidence Summary

**Purpose:** 10-minute Track 2 presentation. All figures below come from existing reports or Parquet outputs; no graph or recommendation computation was rerun for this summary.

## 10-minute structure and speaker cues

| Time | Section | Evidence and cue |
|---|---|---|
| 0:00–2:00 | Research gap and framework | Explain the goal: use Spark DataFrames/SQL for large interaction aggregation, then GraphFrames for graph structure and centrality/community analysis. Review controversy is a separate proposed feature because broad entity/temporal alignment is not established. |
| 2:00–4:00 | Dataset and baseline | L1: 95,208,806 interactions; L2: 2,238 metadata games. Graphs derive from the Equation-1-based shared-audience game relation. The shared-audience recommendation baseline uses 50,000 held-out test users; clearly call it a baseline, not a graph-enhanced recommender. |
| 4:00–7:00 | Live Spark/GraphFrames demonstration | Run the tiny test, then show existing reports/Parquet for the three graphs. Open the directed graph report and show degree, LPA, and PageRank. Explain PageRank values live on vertices; edge Parquet preserves original validated relationships. Do not run full graph analytics live unless time remains. |
| 7:00–9:00 | Preliminary results | Compare graph size/directionality, degree distribution, LPA community counts, top in-degree nodes, and top PageRank vertices. Show baseline NDCG/Recall and cached DataFrame/SQL medians with limitations. |
| 9:00–10:00 | Contributions and tasks | State contribution: a reproducible dual-graph pipeline and audited DataFrame/SQL equivalence, with graph statistics. Remaining work: controlled recommendation comparison if desired, formula approval/static controversy analysis, and final presentation/browser QA. No controversy-aware recommendation result is claimed. |

## Graph comparison

| Graph | Vertices / edges | Degree and weighted-degree evidence | PageRank (vertex scores) | LPA (5 iterations) |
|---|---:|---|---|---|
| Metadata | 2,940 / 6,185 | In-degree rows: 702 vertices, mean 8.811, max 948. Out-degree rows: 2,236 vertices, mean 2.766, max 8. No edge weights in this graph, so weighted degree is not applicable. | Unweighted topology PageRank; mean 1.0, max 172.525. Highest vertex is genre Action (172.525), followed by Indie (106.052) and Strategy (92.000). | 66 communities; largest size 2,027, next 491, next 107. This reflects the current metadata graph topology and five-iteration setting. |
| Behavioral directed | 2,527 / 125,062 | Out-degree mean 49.490, median 50, max 50. In-degree mean 50.226 across 2,490 nonzero-indegree vertices, max 301; 37 vertices have zero in-degree. Weighted out-degree mean 4.354, max 14.229; weighted in-degree mean 4.418, max 27.249. | Unweighted topology PageRank; mean 1.0, max 9.285. Highest vertex: Super Meat Boy (AppID 40800); next Psychonauts, Trine, Braid. | 29 communities; largest size 416, then 390 and 352. |
| Behavioral reciprocal | 2,527 / 199,926 | In/out degree both cover all vertices, mean 79.116, median 70, max 301. Weighted in/out means both 5.911; max 27.249. The graph adds 74,864 reverse edges to the directed relation. | Unweighted topology PageRank; mean 1.0, max 3.264. Highest vertex: Wasteland Angel (AppID 46520), then Insecticide Part 1 and Zombie Pirates. | 17 communities; largest size 715, then 508 and 408. |

Interpretation guardrails: metadata centrality is dominated by shared genre/publisher nodes because this is a bipartite metadata graph. In the directed behavioral graph, in-degree and out-degree are not symmetric; reciprocal construction changes both PageRank ranking and LPA partition sizes. LPA labels are arbitrary IDs, not semantic categories. PageRank scores are unweighted topology scores and are not recommendation rankings. Degree and weighted-degree maxima describe different quantities.

The `pagerank_edges_parquet` outputs are the validated original graph edge attributes/endpoints, not PageRank scores. GraphFrames 0.12.3 returned duplicate `weight` columns when input already included edge weights. PageRank values are persisted in `pagerank_vertices_parquet`.

## Recommendation baseline — verified, not graph-enhanced

The exact held-out test split has 50,000 users and 116,314 interactions. Source parsers use the first delimited field as `user_id` and join game/time files on that explicit key. The recovery verification reproduces the saved shared-audience baseline metrics.

| Metric | @10 | @20 |
|---|---:|---:|
| Precision | 0.086778 | 0.054078 |
| Recall | 0.5806404021 | 0.6570189295 |
| NDCG | 0.4593807543 | 0.4817538872 |

These are results for the Equation-1-based shared-audience baseline inspired by SCGRec. They do not measure GraphFrames PageRank, LPA, or a graph-enhanced recommendation algorithm. The relation set used a deterministic user sample; test-user history came from full L1. One train/test overlapping pair was excluded from evaluation.

## DataFrame / SQL evidence and benchmark

- Validation: 95,208,806 interactions; zero row differences; equal summary and popularity outputs; exact Top-20 match. See `reports/experiments/sql_dataframe_validation_v1.json` and `data/processed/sql_dataframe_validation_v1/`.
- Three-run cached benchmark medians: DataFrame **1.066287 s**; SQL **1.080956 s**. Configuration: Windows 11, Spark 4.2.0, `local[2]`, 4 GB driver, 8 shuffle partitions; 28 logical CPUs and 15.73 GB RAM reported. Results were close (median ratio 1.0138), based on cached local execution. Do not claim a winner or cluster scalability. See `reports/experiments/spark_benchmark_v1.json`.

## Exact evidence paths

- Metadata graph analytics: `data/processed/student_b_graph_analytics/metadata_analytics_v2/graph_analytics_report.json`; Parquet in sibling `*_parquet` folders.
- Directed behavioral analytics: `data/processed/student_b_graph_analytics/behavioral_analytics_v5/graph_analytics_report.json`.
- Reciprocal behavioral analytics: `data/processed/student_b_graph_analytics/behavioral_reciprocal_analytics_v1/graph_analytics_report.json`.
- Graph construction evidence: `reports/experiments/metadata_graph_build_report.json`, `behavioral_graph_v1_build_report.json`, `behavioral_graph_reciprocal_v1_build_report.json`.
- Test split and baseline reproduction: `reports/verification/data_recovery_and_verification_report.md`; saved metrics `data/processed/shared_audience_baseline_v1/shared_audience_evaluation_metrics.csv`.
- SQL/benchmark evidence: `reports/experiments/sql_dataframe_validation_v1.json`, `reports/experiments/spark_benchmark_v1.json`.
- Detailed QA and run history: `data/processed/Student_B_Graph_Analytics/docs/QA_STATUS.md`, `reports/experiments/implementation_status_report.md`.

## Recommended live-demo commands

From the project root, with the existing `.venv_graphframes`:

```powershell
.\.venv_graphframes\Scripts\python.exe tests\test_tiny_graph.py
Get-Content reports\experiments\behavioral_graph_v1_build_report.json
Get-Content data\processed\student_b_graph_analytics\behavioral_analytics_v5\graph_analytics_report.json
Get-Content data\processed\student_b_graph_analytics\behavioral_reciprocal_analytics_v1\graph_analytics_report.json
Get-Content reports\experiments\metadata_analytics_v2_report.json
```

These commands demonstrate existing artifacts without recomputing or overwriting them. If a live algorithm execution is mandatory, use a new output name from the QA reproduction commands and budget time for Spark startup.

## Limitations and open decisions

- Mendeley/Fronkon review data overlaps only two AppIDs across L1/L2/L3; it cannot support a broad joined controversy recommender here.
- Fronkon review counts are cumulative static snapshot totals, not monthly counts. They cover 1,783 L1 games with nonzero positive/negative counts. L1 interaction data has playtime but no calendar timestamps, so temporal feature alignment is not established.
- Controversy formula/fallback and recommendation integration remain team decisions. Fronkon can be presented as a separate proposed static analysis, not as a completed recommendation feature.
- No controlled graph-only or graph-plus-controversy recommendation metrics were generated. Do not imply baseline metrics belong to those models.
- Graph and SQL timings are local `local[2]` observations; no cluster-scale results are available.
