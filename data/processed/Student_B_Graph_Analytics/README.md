# Student B — Steam Graph Analytics

**Course:** Advanced Big Data Tools, Woosong University  
**Track:** Track 2 — Spark DataFrames, Spark SQL and Graph Analytics  
**Project:** Graph-Based Steam Game Recommendation with Spark and GraphFrames  
**Evidence cut-off:** 12 December 2026

This package continues the Student B implementation using Student A's prepared Parquet outputs. It does not regenerate Student A's 95-million-row pipelines or modify source outputs. The current workspace has completed and validated metadata, directed behavioral, and reciprocal behavioral graph builds and GraphFrames analytics. See `docs/QA_STATUS.md` and `reports/experiments/implementation_status_report.md` for evidence and remaining blockers.

## Important evidence limits

- The attached work log records Student A's results, but the actual Student A Python source files and prepared Parquet files were not included in the handover archive. The source implementations have therefore not been independently audited here.
- The exact schema of `top_shared_audience_game_pairs_parquet` is not available in the work log. The code intentionally stops until you inspect that schema and enter the correct edge column names in `config/project_config.json`.
- GraphFrames results are available for `metadata_graph_v1`, `behavioral_graph_v1`, and `behavioral_graph_reciprocal_v1` in `data/processed/student_b_graph_analytics/`.
- Fronkon provides a separate static controversy candidate, not monthly controversy values. Its overlap with L1 and L2 is limited; formula choice and recommender integration remain unapproved. Keep this analysis separate from recommendation results.
- The graph recommendation extension is disabled until the team approves it and a test-interaction Parquet with a confirmed schema is provided.
- The separate probabilistic metadata-context recommender is trained and validation-selected (?=0.6). Three successful test-only recovery runs produced a median runtime of 353.140 seconds; training and validation were not rerun. See [`reports/final_submission_evidence/STUDENT_B_FINAL_EVIDENCE_SUMMARY.md`](reports/final_submission_evidence/STUDENT_B_FINAL_EVIDENCE_SUMMARY.md) for results, runtime evidence, and limitations.

## Package structure

```text
Student_B_Graph_Analytics/
├── README.md
├── requirements-notes.md
├── config/
│   └── project_config.example.json
├── src/
│   ├── project_utils.py
│   ├── inspect_student_a_outputs.py
│   ├── validate_graph_inputs.py
│   ├── build_metadata_graph.py
│   ├── build_behavioral_graph.py
│   ├── run_graph_analytics.py
│   ├── validate_l3_review_aggregates.py
│   └── run_graph_recommendation_extension.py
├── tests/
│   └── test_tiny_graph.py
├── docs/
│   ├── B1_Formula_Audit.md
│   ├── B2_Dual_Graph_Schema.md
│   ├── B3_GraphFrames_Analytics_Plan.md
│   ├── B4_Review_Controversy_Method.md
│   ├── B5_Recommendation_Evaluation.md
│   ├── DATASET_INVENTORY.md
│   ├── RESEARCH_DESIGN_DECISION.md
│   └── QA_STATUS.md
└── New_Steam_Graph_Analytics_Study_Guide_Final.html
```

## 1. Prepare the local configuration

Open PowerShell in the project root:

```powershell
cd D:\SparkProjects\SteamGraphAnalytics
```

Copy the example configuration into the Student B package. Keep the example file unchanged:

```powershell
Copy-Item .\Student_B_Graph_Analytics\config\project_config.example.json `
          .\Student_B_Graph_Analytics\config\project_config.json
```

Edit `project_config.json` if the Student B folder is placed somewhere else. The default project root is the one reported by Student A: `D:\SparkProjects\SteamGraphAnalytics`.

**Before building Graph 2:** inspect the actual edge Parquet schema. Set `columns.edge_src`, `columns.edge_dst` and `columns.edge_weight` to the confirmed column names. These fields must contain numeric AppIDs and a numeric relation weight. Set `columns.edge_rank` only if an actual rank field exists. Do not guess.

## 2. Activate the recorded environment

```powershell
cd D:\SparkProjects\SteamGraphAnalytics
.\.venv\Scripts\Activate.ps1
$env:HADOOP_HOME = "D:\hadoop-3.5.0\hadoop-3.5.0\hadoop-3.5.0"
$env:PATH = "$env:HADOOP_HOME\bin;$env:PATH"
python --version
python -m pip show pyspark
python -m pip show graphframes-py
```

Recorded environment: Python 3.11.9, Spark/PySpark 4.3.0, Java 17.0.20.1 and `graphframes-py` 0.12.3. Confirm the values on the machine. Do not upgrade versions without a specific compatibility reason.

## 3. Install GraphFrames Python package

```powershell
python -m pip install "graphframes-py==0.12.3"
```

The Python package is the client wrapper. Spark also needs the matching JVM package. The scripts configure this Maven artifact when creating the GraphFrames Spark session:

```text
io.graphframes:graphframes-spark4_2.13:0.12.3
```

The first GraphFrames run may need internet access to resolve/download the Maven dependency. Confirm the Scala/Spark compatibility against the installed Spark distribution before running on another environment.

## 4. Run the work in this order

Run from the project root, with the configuration file path adjusted to where you put it.

### Step 1 — Inspect Student A outputs (do this first)

```powershell
python .\Student_B_Graph_Analytics\src\inspect_student_a_outputs.py `
  --config .\Student_B_Graph_Analytics\config\project_config.json
```

This reads the schemas and a five-row sample from L1, L2, L3 monthly aggregates and Student A's shared-audience edge output. It does not count the full 95-million-row L1 file unless you add `--full-counts`.

Open `reports\student_b\student_a_output_inspection.json`. Confirm the edge source, destination and weight fields from actual values, not just their names. Then update the local config.

### Step 2 — Validate graph inputs

```powershell
python .\Student_B_Graph_Analytics\src\validate_graph_inputs.py `
  --config .\Student_B_Graph_Analytics\config\project_config.json
```

If the edge mapping is blank, the script writes `graph_input_validation.json` with the schema and sample, then stops with `WAITING_FOR_EDGE_COLUMN_MAPPING`. This is expected until the mapping is completed.

### Step 3 — Build Graph 1 (metadata)

```powershell
python .\Student_B_Graph_Analytics\src\build_metadata_graph.py `
  --config .\Student_B_Graph_Analytics\config\project_config.json
```

This creates game, genre and publisher vertices, plus `has_genre` and `published_by` edges. It does not create developer nodes or reinterpret the neutral `metadata_attr_1/2/3` columns. Publisher strings are not split on commas.

### Step 4 — Build Graph 2 (behavioural)

Only after Step 1 and Step 2 confirm the true edge schema:

```powershell
python .\Student_B_Graph_Analytics\src\build_behavioral_graph.py `
  --config .\Student_B_Graph_Analytics\config\project_config.json
```

The default does not add reverse edges. If the source is not reciprocal, discuss the intended direction first. Only set `graph.add_reverse_edges=true` after confirming that a bidirectional graph is appropriate for the planned analysis.

### Step 5 — Test GraphFrames on a tiny graph

```powershell
python .\Student_B_Graph_Analytics\tests\test_tiny_graph.py
```

This checks in-degree, out-degree, Label Propagation, ordinary PageRank and source-personalized PageRank on four synthetic vertices. It does not use or alter the project data.

### Step 6 — Run real graph analytics

```powershell
python .\Student_B_Graph_Analytics\src\run_graph_analytics.py `
  --config .\Student_B_Graph_Analytics\config\project_config.json `
  --graph behavioral

python .\Student_B_Graph_Analytics\src\run_graph_analytics.py `
  --config .\Student_B_Graph_Analytics\config\project_config.json `
  --graph metadata
```

The behavioral run is the main algorithmic graph. The metadata graph is mainly an interpretable entity graph. PageRank in this API call is topology-based; the script does not pass edge weights into PageRank. Weighted out-degree is calculated separately.

### Step 7 — Validate L3 monthly review aggregates

```powershell
python .\Student_B_Graph_Analytics\src\validate_l3_review_aggregates.py `
  --config .\Student_B_Graph_Analytics\config\project_config.json
```

This checks keys, periods, counts and positive share. It does not populate controversy.

### Step 8 — Optional recommendation extension

The recommendation extension is disabled by default. Before enabling it, the team must approve the proposed method in `docs/B5_Recommendation_Evaluation.md`, confirm reciprocal graph edges, run LPA, and provide a test-interaction Parquet file with `user_id` and `app_id` columns. The example config expects it at `data/processed/scgrec_test_interactions_parquet`.

Only then set `recommendation_extension.enabled` to `true` and run:

```powershell
python .\Student_B_Graph_Analytics\src\run_graph_recommendation_extension.py `
  --config .\Student_B_Graph_Analytics\config\project_config.json
```

Do not create the test Parquet by guessing how `test_game.txt` rows map to users. Inspect the actual raw split format or reuse a verified Student A parser first.

## 5. Output protection

The scripts write new Student B output folders and use `errorifexists`. They do not overwrite Student A's Parquet outputs. If a Student B output already exists, choose a new `--output-name`. This package has no overwrite mode.

## 6. Current project status

| Item | State from supplied evidence | What remains |
|---|---|---|
| Workstream | Current verified state | Remaining work |
|---|---|---|
| L1/L2 inputs and DataFrame/SQL | 95.2M interactions; SQL equivalence PASS and Top-20 exact match | None for the completed equivalence task. |
| Graph construction and analytics | Metadata, directed behavioral, and reciprocal behavioral outputs completed and validated below | No analytics rerun is required for the presentation. |
| Shared-audience and probabilistic recommendation | Shared-audience baseline metrics are reproduced; probabilistic model selected α=0.6 by validation NDCG@20 and its test-only recovery exceeded baseline on all six reported metrics | Evidence is consolidated in `reports/final_submission_evidence/STUDENT_B_FINAL_EVIDENCE_SUMMARY.md`; no uncertainty/significance test is recorded. |
| Fronkon controversy | Separate static proposal; 1,783 L1 games have usable review counts | Formula, fallback policy, and integration require team approval; overlap/temporal limits remain. |
| Browser QA | Static checks passed | Interactive desktop/mobile review remains. |

## 7. Verified graph analytics outputs

| Graph | Vertices | Edges | Analytics folder | Key result |
|---|---:|---:|---|---|
| Metadata | 2,940 | 6,185 | `metadata_analytics_v2` | 66 LPA communities; topology-only PageRank. |
| Behavioral directed | 2,527 | 125,062 | `behavioral_analytics_v5` | 29 LPA communities; weighted degrees are reported separately from unweighted PageRank. |
| Behavioral reciprocal | 2,527 | 199,926 | `behavioral_reciprocal_analytics_v1` | 17 LPA communities; 74,864 reverse edges synthesized. |

Every analytics report records graph sizes, degree summaries, LPA and PageRank settings/results, and runtimes. Output validation confirms degree sums equal edge counts, PageRank edge endpoints match graph inputs, and LPA/PageRank cover every vertex. Some nulls are structural: missing in-degree for zero-in-degree nodes in the directed graph, absent original rank for synthesized reverse edges, and missing display names for 399 behavioral vertices.

The PageRank edge output is the validated input edge table. In GraphFrames 0.12.3, PageRank's returned edge frame had ambiguous duplicate `weight` columns when input edges already contained `weight`; PageRank scores are stored on vertices. The script retains unweighted topology-based PageRank and exports the original edge attributes for consistency checks.

## 8. Academic integrity and presentation rules

For the 10-minute presentation outline, graph comparison, exact evidence paths, verified baseline metrics, benchmark caveats, and live-demo commands, see [`reports/experiments/presentation_evidence_summary.md`](../../../reports/experiments/presentation_evidence_summary.md).

1. Call the shared-audience method an **Equation-1-based shared-audience baseline inspired by SCGRec**, not a full SCGRec reproduction.
2. Report actual outputs only after execution. The probabilistic recommender has been run; its full-run report records the original test-stage failure, with validation and fitted-model evidence saved separately from the completed test-only recovery.
3. Do not claim L3 broadly enriches L1/L2. The recorded overlap is two AppIDs.
4. Do not treat SCGRec playtime as calendar time.
5. Do not call global PageRank personalized PageRank. Do not call unweighted PageRank weighted PageRank.
6. Do not claim a performance winner from three local benchmark runs. Student A's medians are close.
7. Clearly state that the shared-audience relation set was generated from a deterministic user sample while test-user histories used full L1 training data.
8. Record the actual Python, Spark, Java and GraphFrames versions, graph sizes, runtime, input/output schemas and any warnings.

See [`docs/QA_STATUS.md`](docs/QA_STATUS.md) for the exact static tests passed and runtime checks that remain unexecuted.

## References

- Yang et al., “Large-scale Personalized Video Game Recommendation via Social-aware Contextualized Graph Neural Network,” WWW 2022, DOI: https://doi.org/10.1145/3485447.3512273.
- Wan and Sam, “From praise to polarization: the role of controversial reviews in shaping consumer behavior in the PC game market,” DOI: https://doi.org/10.1057/s41270-024-00359-2.
- Mendeley Data, “Steam Games Metadata and Player Reviews (2020–2024),” Version 2, DOI: https://doi.org/10.17632/jxy85cr3th.2.
- GraphFrames documentation: https://graphframes.io/.
- Steamworks `IUserReviewsService/GetAppReviews`: https://partner.steamgames.com/doc/webapi/IUserReviewsService.
