# Figure source data and metric mapping

This mapping records the saved evidence used for figures A–I. The generator performs count and value assertions before rendering; the validation checks cover exported graph counts, saved build/analytics report counts, metadata types and relations, synthesized reverse-edge count, community memberships, baseline/recovery/comparison metrics, and the final summary table.

## Graph sources and plotted fields

| Figure | Saved source(s), relative to project root | Fields and transformations |
|---|---|---|
| A | `data/processed/Student_B_Graph_Analytics/reports/final_submission_evidence/graph_visualizations/data/behavioral_graph_full.json.gz`; `.../centrality_information.json.gz`; verification at `.../verification_report.json`; corroborating `data/processed/Student_B_Graph_Analytics/behavioral_graph_v1/behavioral_graph_build_report.json` and `.../behavioral_analytics_v5/graph_analytics_report.json` | All 2,527 `vertices[].id` and 125,062 `edges[].src/dst` are plotted. Layout is a deterministic NetworkX spring layout on a simple undirected projection; the rendered edge layer retains every exported directed edge. Arrowheads are sampled with a fixed seed for legibility. Node area scales with saved behavioral `pagerank.pagerank`. |
| B | `.../graph_visualizations/data/reciprocal_behavioral_graph_full.json.gz`; `.../centrality_information.json.gz`; `.../verification_report.json`; `data/processed/Student_B_Graph_Analytics/behavioral_graph_reciprocal_v1/behavioral_graph_build_report.json`; `.../behavioral_reciprocal_analytics_v1/graph_analytics_report.json` | All 2,527 vertices and 199,926 directed edges are plotted. Edge field `is_reverse_synthesized` separates 74,864 synthesized reverse edges from original edges; synthetic reverse edges are dashed plum. Node area uses saved reciprocal PageRank. Arrowheads show only a fixed-seed sample. |
| C | `.../graph_visualizations/data/metadata_graph_full.json.gz`; `.../centrality_information.json.gz`; `.../verification_report.json`; `data/processed/Student_B_Graph_Analytics/metadata_graph_v1/metadata_graph_build_report.json`; `.../metadata_analytics_v2/graph_analytics_report.json` | All vertices use `vertex_type` (`game`, `genre`, `publisher`); all edges use `relationship` (`has_genre`, `published_by`) and `src/dst`. Shape and colour map types/relationships. Saved metadata PageRank controls node area where available. |
| D | `.../graph_visualizations/data/community_information.json.gz`; `.../verification_report.json`; `data/processed/Student_B_Graph_Analytics/behavioral_analytics_v5/graph_analytics_report.json`; `.../behavioral_reciprocal_analytics_v1/graph_analytics_report.json` | Count saved `vertex_communities[].label` memberships per graph. Sort resulting group sizes descending and plot rank against size. The labels remain numeric algorithm outputs and receive no semantic interpretation. |
| E | `.../graph_visualizations/data/centrality_information.json.gz` | Use only non-null `vertices[].in_degree.inDegree` values. Directed distribution includes 2,490 saved rows; reciprocal includes 2,527. Plot the empirical complementary cumulative distribution `count(value >= k) / number_of_saved_values` on log-log axes. No missing value is converted to zero. |
| F | `.../graph_visualizations/data/centrality_information.json.gz` | Sort the 2,527 saved directed behavioral `vertices[].pagerank.pagerank` values descending; plot value against one-based rank on log-log axes. This is the saved unweighted GraphFrames PageRank output. |

The graph counts are independently checked against the full JSON exports, the visualization `verification_report.json`, and the corresponding graph build and analytics reports. The verification report records `status=PASS` and `all_full_graph_counts_match_reports=true`. The visualization exports, not the app's overview subset, are the graph-figure source.

## Recommendation sources and transformations

Recommendation figures use the latest probabilistic test recovery with selected alpha 0.6. They do not use Stage A alpha 0.9 results.

| Source | Use |
|---|---|
| `data/processed/Student_B_Graph_Analytics/probabilistic_recommender_v1/test_recovery_v1/test_recovery_report.json` | Probabilistic metrics, selected alpha, test population, recovery status and leakage/exclusion evidence. |
| `data/processed/shared_audience_baseline_v1/shared_audience_evaluation_metrics.csv` | Baseline Precision, Recall, and NDCG at k=10 and k=20 and evaluated user count. |
| `data/processed/Student_B_Graph_Analytics/reports/final_submission_evidence/PROBABILISTIC_VS_BASELINE_TEST_COMPARISON.csv` | Saved absolute and relative comparison values. |
| `data/processed/Student_B_Graph_Analytics/reports/final_submission_evidence/STUDENT_B_FINAL_EVIDENCE_SUMMARY.md` | Human-readable independent summary of the same six test comparisons. |

The generator asserts all six model and baseline values, the 50,000-user denominator, and the absolute and relative differences against the saved comparison CSV. It also checks the rendered-summary table to its published precision. Figures G and H use the shared 50,000-user held-out test population; the saved recovery report records alpha=0.6 selected on validation, no training or validation rerun for recovery, no test labels used for fitting/model selection, and one documented overlap-pair exclusion.

| Metric | Probabilistic α=0.6 | Shared-audience baseline | Absolute change | Relative change |
|---|---:|---:|---:|---:|
| Precision@10 | 0.09314400000000611 | 0.0867779999999716 | +0.00636600000003451 | +7.335960727% |
| Recall@10 | 0.5922051459992351 | 0.5806404021012163 | +0.01156474389801879 | +1.991722218% |
| NDCG@10 | 0.47099277153989233 | 0.4593807543017853 | +0.01161201723810703 | +2.527754402% |
| Precision@20 | 0.057533000000004185 | 0.05407800000000906 | +0.003454999999995126 | +6.388919709% |
| Recall@20 | 0.6740432403234743 | 0.6570189295103379 | +0.01702431081313642 | +2.591144646% |
| NDCG@20 | 0.49427461515561283 | 0.48175388718177115 | +0.01252072797384168 | +2.598988468% |

Relative change is `(probabilistic − baseline) / baseline × 100%`. The absolute-change panels show the same difference multiplied by 100, i.e. percentage points on the displayed 0–1 metric scale.

## Integrity and interpretation limits

- The graph figures include the complete saved graph vertex and edge arrays. Arrowheads are a readability overlay only; all edges remain in the edge collection.
- Force-directed positions are deterministic for the saved edge topology and seed, but encode no graph quantity beyond connectivity. Behavioral node sizes use actual saved PageRank. The metadata plot uses saved metadata PageRank only where provided.
- In-degree figures do not infer zero for absent/null rows. The directed panel's denominator is the 2,490 available values, not all 2,527 vertices.
- Recommendation comparisons are descriptive point estimates. Saved artifacts do not provide confidence intervals, paired user-level uncertainty, or a statistical significance test.
- Recommendation ranking scores are not presented as calibrated probabilities. No raw user identifiers are included.
- No graph, recommendation, or held-out labels were generated or altered for these figures.
