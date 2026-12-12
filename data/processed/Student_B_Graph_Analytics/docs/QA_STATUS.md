# QA Status — Steam Graph Analytics

**QA run date:** 6 December 2026

## Verified runtime results

| Check | Result | Evidence |
|---|---|---|
| Prepared inputs and graph input mapping | PASS | `reports/experiments/graph_input_validation.json`; workspace inputs and source reports inspected. |
| Metadata graph build | PASS | 2,940 vertices, 6,185 edges; `reports/experiments/metadata_graph_build_report.json`. |
| Directed behavioral graph build | PASS | 2,527 vertices, 125,062 directed edges; `reports/experiments/behavioral_graph_v1_build_report.json`. |
| Reciprocal behavioral graph build | PASS | 2,527 vertices, 199,926 edges (74,864 synthesized reverses); `reports/experiments/behavioral_graph_reciprocal_v1_build_report.json`. |
| GraphFrames tiny test | PASS | Previously run under `.venv_graphframes` on the recorded Spark 4.2.0 / GraphFrames 0.12.3 environment. |
| Metadata analytics | PASS | `data/processed/student_b_graph_analytics/metadata_analytics_v2`; `reports/experiments/metadata_analytics_v2_report.json`. |
| Directed behavioral analytics | PASS | `data/processed/student_b_graph_analytics/behavioral_analytics_v5`; report and Parquet validation complete. |
| Reciprocal behavioral analytics | PASS | `data/processed/student_b_graph_analytics/behavioral_reciprocal_analytics_v1`; report and Parquet validation complete. |
| Degree totals / edge consistency | PASS | For each graph, in-degree and out-degree sums equal edge count; saved PageRank edge endpoints exactly match graph input. |
| Vertex coverage | PASS | LPA and PageRank each contain one row per graph vertex (2,940 metadata; 2,527 behavioral). |
| DataFrame vs Spark SQL | PASS | 95,208,806 rows; zero differences; exact Top-20 match in `reports/experiments/sql_dataframe_validation_v1.json`. |
| DataFrame vs SQL benchmark | PASS, bounded | Three-run cached `local[2]` benchmark; medians 1.066 s and 1.081 s. Not a general performance claim. |
| Held-out split user mapping | PASS, source audited | `Steam_Graph_Analytics - Data Procss/src/run_shared_audience_baseline.py` reads the explicit first-field `user_id`; `src/prepare_split_time_coverage_report.py` joins game/time rows by that key. Recovery report verifies 50,000 users and 116,314 interactions per split. |

Expected nullable fields: directed in-degree and weighted in-degree omit 37 zero-in-degree vertices; reverse `source_rank` is null on 74,864 synthesized reciprocal edges; LPA/PageRank `vertex_name` is null on 399 behavioral vertices. Metadata `app_id` is null for 702 non-game vertices. No other nulls were found in the checked outputs.

## Passed static checks

| Check | Result | Evidence |
|---|---|---|
| Python source syntax | PASS | `python -m compileall -q src tests` completed without syntax errors. |
| Example configuration | PASS | `project_config.example.json` parsed as valid JSON. |
| HTML parsing | PASS | Parsed with BeautifulSoup/lxml; internal `href="#..."` targets exist. |
| HTML section structure | PASS | Seven numbered project parts plus the introductory hero section. |
| HTML element IDs | PASS | No duplicate IDs. |
| Inline JavaScript syntax | PASS | Extracted inline script passed `node --check`. |
| Content checks | PASS | Actual L1/L2/L3 counts, matching limitation, unknown metadata fields and NULL controversy state appear in the guide. |
| Package inventory | PASS | README, config example, eight Python source modules, tiny test and research documentation are present. |

## Not executed / blocked

| Check | Status | Reason |
|---|---|---|
| New recommendation comparisons / alpha tuning | NOT RUN | No new recommendation experiment ran in this presentation-prep task. The verified baseline remains labeled shared-audience; controversy alpha must be tuned on validation only. |
| Controversy-aware recommendation | BLOCKED / NOT RUN | Only two AppIDs overlap L1/L2 with Mendeley/Fronkon review data; temporal alignment is unavailable and formula/integration decisions remain pending. |
| Fronkon static controversy analysis | PROPOSED ONLY | 1,783 L1 games have non-zero positive/negative counts, but formula choice and use remain unapproved. Keep separate from recommendations. |
| Browser interaction test of final HTML | NOT RUN | Browser navigation to the generated local file and local HTTP page was blocked by the build environment. Static HTML and JavaScript checks passed, but desktop/mobile sidebar behaviour must still be opened and clicked on the user's machine. |

## Reproduction commands

The existing outputs are preserved. To reproduce analytics into additional folders, use a new `--output-name` each time:

```powershell
.\.venv_graphframes\Scripts\python.exe tests\test_tiny_graph.py
.\.venv_graphframes\Scripts\python.exe src\run_graph_analytics.py --config config\project_config.json --graph-name metadata_graph_v1 --output-name metadata_analytics_v3
.\.venv_graphframes\Scripts\python.exe src\run_graph_analytics.py --config config\project_config.json --graph-name behavioral_graph_v1 --output-name behavioral_analytics_v6
.\.venv_graphframes\Scripts\python.exe src\run_graph_analytics.py --config config\project_config_reciprocal.json --graph-name behavioral_graph_reciprocal_v1 --output-name behavioral_reciprocal_analytics_v2
```

Recommendation experiments must wait for verified held-out split materialization and research approval; see `reports/experiments/implementation_status_report.md`.

