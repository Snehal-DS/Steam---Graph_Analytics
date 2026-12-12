# Implementation Status — Graph Analytics

**Updated:** 6 December 2026  
**Runtime:** Windows, Python 3.13.7, Java 17, PySpark 4.2.0, GraphFrames 0.12.3, `local[2]`

## Completed and verified

- Reused prepared L1/L2 and shared-audience outputs; no raw inputs or prior completed outputs were overwritten.
- Metadata graph: 2,940 vertices / 6,185 edges; analytics in `data/processed/student_b_graph_analytics/metadata_analytics_v2`.
- Directed behavioral graph: 2,527 vertices / 125,062 edges; analytics in `data/processed/student_b_graph_analytics/behavioral_analytics_v5`.
- Reciprocal behavioral graph: 2,527 vertices / 199,926 edges; analytics in `data/processed/student_b_graph_analytics/behavioral_reciprocal_analytics_v1`. The build added 74,864 reverse edges.
- Each analytics folder contains in/out degree, weighted in/out degree where edge weights exist, LPA labels, PageRank vertices, PageRank edge evidence, and a completion report.
- Validation confirms degree sums equal edge counts; PageRank edge endpoints match their graph inputs; LPA and PageRank have one row per vertex. All analytics Parquet outputs have `_SUCCESS` markers.
- Nulls are structural: 37 vertices without in-degree rows in the directed graph; 74,864 null `source_rank` values for synthesized reciprocal edges; 399 null behavioral display names; 702 null metadata `app_id` values for non-game vertices.
- Existing DataFrame/SQL validation and cached local benchmark remain as previously reported; they were not rerun.

## PageRank edge-write diagnosis

Earlier partial runs (`behavioral_analytics_v1`, `behavioral_analytics_v2`, and `behavioral_analytics_v4`) were preserved. Their degree, weighted-degree, LPA, and PageRank vertex datasets have successful Parquet commit markers, but they have no PageRank edge output or completion report.

The first observed stack trace identified Spark `AMBIGUOUS_REFERENCE`: PageRank output exposed duplicate `weight` fields because the input graph already has an edge `weight`. This is a schema ambiguity, not a Parquet filesystem/partition failure. `src/run_graph_analytics.py` now writes the validated original edge table to `pagerank_edges_parquet`; PageRank scores remain in `pagerank_vertices_parquet`. A later clean run completed. Spark still emits a shutdown warning when removing a downloaded Ivy JAR from its temporary directory, but both final analytics commands exit successfully and their outputs validate.

## Comparison with construction reports

Analytics graph sizes match the graph build reports exactly. The directed graph preserves the original directed top-50 edge set; its in-degree rows cover 2,490 vertices and its in/out degree sums are each 125,062. Reciprocal degrees cover all 2,527 vertices and sum to 199,926 in each direction. Metadata analytics reports 2,940 vertices and 6,185 edges, matching its build report. PageRank is topology-based and unweighted in all cases; weighted degree is a separate sum of input edge weights.

## Research blockers (investigated, not executed)

- **Held-out user mapping:** authoritative parser evidence exists. `Steam_Graph_Analytics - Data Procss/src/run_shared_audience_baseline.py` parses each test game line first field as `user_id`; `src/prepare_split_time_coverage_report.py` parses both game and time lines the same way and joins on that key before pairing game/playtime values. The recovery audit verifies 50,000 unique users, 116,314 interactions, and zero game/time key or array-length mismatches for test and validation. The existing shared-audience test baseline is traceable to that explicit ID field. This task did not run new recommendation comparisons or tune alpha; future controversy tuning must use validation only and keep test held out.
- **Review overlap:** the data recovery report finds only two AppIDs shared among L1, L2, and Mendeley/Fronkon review data. This is inadequate for broad controversy-aware recommender evaluation.
- **Fronkon:** static cumulative positive/negative review counts cover 1,783 L1 games with non-zero counts. They can support a separate proposed static controversy analysis, subject to the team selecting/approving the formula and fallback policy. They are not monthly values and cannot be temporally aligned to L1 playtime interactions, which lack calendar timestamps. No alpha tuning or controversy recommender ran.
- **Environment:** benchmark evidence applies to cached local `local[2]` only; do not claim a general performance winner.

## Presentation evidence and commands

Run from the project root with the existing `.venv_graphframes`. Use new output names if repeating; the scripts refuse existing output folders.

```powershell
.\.venv_graphframes\Scripts\python.exe tests\test_tiny_graph.py
.\.venv_graphframes\Scripts\python.exe src\run_graph_analytics.py --config config\project_config.json --graph-name metadata_graph_v1 --output-name metadata_analytics_v3
.\.venv_graphframes\Scripts\python.exe src\run_graph_analytics.py --config config\project_config.json --graph-name behavioral_graph_v1 --output-name behavioral_analytics_v6
.\.venv_graphframes\Scripts\python.exe src\run_graph_analytics.py --config config\project_config_reciprocal.json --graph-name behavioral_graph_reciprocal_v1 --output-name behavioral_reciprocal_analytics_v2
```

Current detailed QA evidence is in `data/processed/Student_B_Graph_Analytics/docs/QA_STATUS.md`.


The recommendation baseline is specifically the **Equation-1-based shared-audience baseline**, not a graph-enhanced recommendation model. Its test metrics are documented in `reports/verification/data_recovery_and_verification_report.md`; benchmark and SQL equivalence evidence are in `reports/experiments/spark_benchmark_v1.json` and `reports/experiments/sql_dataframe_validation_v1.json`.

Suggested 10-minute sequence: 0:00–2:00 research gap/framework; 2:00–4:00 datasets/baseline; 4:00–7:00 live Spark/GraphFrames demo; 7:00–9:00 preliminary results; 9:00–10:00 contributions/tasks. Presenter cues are in `reports/experiments/presentation_evidence_summary.md`.

