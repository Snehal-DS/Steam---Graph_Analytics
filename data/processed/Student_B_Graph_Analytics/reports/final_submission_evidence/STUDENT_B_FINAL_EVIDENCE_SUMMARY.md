# Student B Final Evidence Summary

**Evidence cut-off:** 12 December 2026  
**Scope:** Existing Student B graph analytics and the completed probabilistic recommender plus test-only recovery. No model or metric was regenerated for this summary.

## Executive result

The validation-selected probabilistic recommender used **α = 0.6**, selected by mean validation NDCG@20 from the configured 11-value grid. The saved test-only recovery evaluated the frozen model on 50,000 held-out users. It exceeded the saved shared-audience baseline on all six reported test metrics. This is a descriptive comparison on the evaluated split; no uncertainty or significance test is present in the saved evidence.

The original full-run `run_report.json` remains **FAILED** because its test branch referenced undefined `test_candidates`. Training and validation results were saved before that failure. The separate test-only recovery loaded the saved α and coefficients, did not rerun training or validation, and completed the held-out evaluation. Read the two reports together; do not describe the full-run process itself as completed end-to-end.

## Graph evidence

| Graph | Vertices | Directed edges | Additional verified evidence | Source |
|---|---:|---:|---|---|
| Metadata | 2,940 (2,238 games; 22 genres; 680 publishers) | 6,185 (3,842 `has_genre`; 2,343 `published_by`) | 0 missing source/destination vertices; 66 LPA communities in metadata analytics | `metadata_graph_v1/metadata_graph_build_report.json`; `metadata_analytics_v2/graph_analytics_report.json` |
| Behavioral directed | 2,527 | 125,062 | In-degree: 2,490 nonzero vertices; min 1, median 38, mean 50.225703, max 301. LPA: 29 communities. | `behavioral_graph_v1/behavioral_graph_build_report.json`; `behavioral_analytics_v5/graph_analytics_report.json`; `behavioral_analytics_v5/in_degree_parquet/` |
| Behavioral reciprocal | 2,527 | 199,926 | 74,864 synthesized reverse edges. In-degree: min 5, median 70, mean 79.115948, max 301. LPA: 17 communities; community sizes min 1, median 54, mean 148.647059, max 715. | `behavioral_graph_reciprocal_v1/behavioral_graph_build_report.json`; `behavioral_reciprocal_analytics_v1/graph_analytics_report.json`; `behavioral_reciprocal_analytics_v1/in_degree_parquet/` |

Graph Parquet data is in the corresponding `vertices_parquet/`, `edges_parquet/`, `in_degree_parquet/`, and `label_propagation_parquet/` folders. Analytics reports describe PageRank as unweighted/topology-based; do not call it weighted or personalized PageRank.

## Probabilistic recommender protocol and selection

The configured model is `sigmoid(beta_0 + beta_B * log1p(B) + alpha * C)`, with the context offset fixed at each α, L2 regularization on βB only, βB ≥ 1e-6, and the configured 1e-6 projected-gradient tolerance. The final run used the configured 25,000-user deterministic training cohort outside graph-builder membership and negative-sampling seed 20261211.

| α | Validation NDCG@10 | Validation NDCG@20 | Fit iterations | Final projected-gradient norm |
|---:|---:|---:|---:|---:|
| 0.0 | 0.459916244354 | 0.481956689329 | 4 | 1.259101363e-9 |
| 0.1 | 0.465243881443 | 0.486964139988 | 4 | 1.416728338e-9 |
| 0.2 | 0.468445094724 | 0.490056066375 | 4 | 1.631861409e-9 |
| 0.3 | 0.470778920112 | 0.492484683433 | 4 | 1.918291799e-9 |
| 0.4 | 0.471515905925 | 0.493655468854 | 4 | 2.289218370e-9 |
| 0.5 | 0.471621832066 | 0.494256349455 | 4 | 2.760360038e-9 |
| **0.6** | **0.471268736658** | **0.494268183473** | **4** | **3.351121378e-9** |
| 0.7 | 0.470586752008 | 0.493959616557 | 4 | 4.085169075e-9 |
| 0.8 | 0.470201381895 | 0.493766001533 | 4 | 4.990776012e-9 |
| 0.9 | 0.469486023091 | 0.493328167487 | 4 | 6.101195409e-9 |
| 1.0 | 0.468675942864 | 0.492923882782 | 4 | 7.455028397e-9 |

**Selection:** α=0.6 maximized validation mean NDCG@20; the configured smaller-α tie-break did not need to resolve a tie. Its saved fit is β₀ = −2.677377381006059 and βB = 1.576686885688293, with loss **0.36637087590155415**, 4 iterations, and projected-gradient norm **3.3511213780536434e-9**. The βB lower bound is satisfied.

Source: `config/probabilistic_recommender_v1.json`, `probabilistic_recommender_v1/validation_alpha_selection.json`, and `probabilistic_recommender_v1/model_coefficients.json`.

## Leakage, candidate coverage, and held-out evaluation

- Graph membership preflight passed for the configured predicate `pmod(xxhash64(user_id),39)==0`: 100,302 current L1 users matched the documented count; edge-key differences and edge weight/rank mismatches were zero. There is no historical graph-member manifest, so exact identity of the original contributor population is not independently proven.
- The selected 25,000 training users had zero graph-builder overlap. The report records target removal from positive feature histories, known-positive exclusion from sampled negatives, and zero L1/validation interaction overlap.
- Training positive-target coverage was 562,817 / 601,612 = **93.5515%**, above the configured 50% minimum. Training examples: 562,817 positive and 2,161,549 sampled negative rows.
- Test split: 50,000 users and 116,314 raw user/game pairs. Exactly the documented pair `(76561197973222695, 220)` was excluded, leaving 116,313 relevance pairs; no L1/test pairs remained after that exclusion.
- Test candidate universe after seen-game filtering: 9,836,175 user/candidate pairs. Relevant-target candidate coverage: 107,891 / 116,313 = **92.7592%**.
- Test labels were not used for model fitting or validation alpha selection. The recovery report records `training_rerun=false`, `validation_rerun=false`, and `test_labels_used_for_model_selection_or_fitting=false`.

Sources: `probabilistic_recommender_v1/run_report.json`, `probabilistic_recommender_v1/test_recovery_v1/test_recovery_report.json`, and `probabilistic_recommender_v1/pilot_report.json` where pilot-only details apply.

## Test comparison

The baseline source is `shared_audience_baseline_v1/shared_audience_evaluation_metrics.csv`; its `methodology.txt` confirms the sampled shared-audience graph, top-50 neighbors, seen-game exclusion, and known overlap-pair exclusion. Both result files report 50,000 users, and the recovery report records the same single overlap exclusion. The CSV companion contains the values and deltas below.

| Metric | Probabilistic α=0.6 | Shared-audience baseline | Absolute change | Relative change |
|---|---:|---:|---:|---:|
| Precision@10 | 0.093144000000 | 0.0867779999999716 | +0.006366000000 | +7.3360% |
| Recall@10 | 0.592205145999 | 0.5806404021012163 | +0.011564743898 | +1.9917% |
| NDCG@10 | 0.470992771540 | 0.4593807543017853 | +0.011612017238 | +2.5278% |
| Precision@20 | 0.057533000000 | 0.05407800000000906 | +0.003455000000 | +6.3889% |
| Recall@20 | 0.674043240323 | 0.6570189295103379 | +0.017024310813 | +2.5911% |
| NDCG@20 | 0.494274615156 | 0.48175388718177115 | +0.012520727974 | +2.5990% |

The probabilistic model is higher on all six reported metrics on this evaluation. This comparison is descriptive: no bootstrap, confidence interval, or significance test is available in the saved evidence. The sampled-negative training objective also means probability outputs are conditional on the sampling design and are not population-calibrated play probabilities.

## Runtime and reproducibility

| Operation | Recorded runtime | Evidence and interpretation |
|---|---:|---|
| Pilot v1 | 113.622 s | Failed at α=0.0 with the earlier projected-gradient optimizer; historical evidence only. |
| Pilot v2 | 334.727 s | Candidate preparation and three-alpha validation-diagnostic pilot; not comparable to full run or recovery. |
| Full configured run | 932.926 s | Training plus 11-alpha validation and setup, then failed before test due undefined `test_candidates`; saved fit/selection artifacts are available. Runtime is not split into training and validation components. |
| Test-only recovery | 282.912 s | Loaded saved α=0.6 and evaluated the held-out split without training or validation. |

These are different workloads; there are not three comparable repeated timings and no valid three-run median. Spark settings are in `config/probabilistic_recommender_v1.json`. The recovery's saved execution log records completion; the full run's log is empty, so its Spark warnings cannot be reconstructed from that log.

## Commands and artifact map

Configured full-run command (historical; do not rerun to recover test results):

```powershell
python data/processed/Student_B_Graph_Analytics/src/run_probabilistic_recommender.py --config data/processed/Student_B_Graph_Analytics/config/probabilistic_recommender_v1.json
```

Completed test-only recovery command:

```powershell
python data/processed/Student_B_Graph_Analytics/src/run_probabilistic_recommender.py --config data/processed/Student_B_Graph_Analytics/config/probabilistic_recommender_v1.json --resume-test-evaluation
```

Key evidence paths:

- Validation and model: `probabilistic_recommender_v1/validation_alpha_selection.json`, `probabilistic_recommender_v1/model_coefficients.json`.
- Full-run status and graph/cohort checks: `probabilistic_recommender_v1/run_report.json` (status FAILED at the original test-stage defect).
- Held-out results and integrity: `probabilistic_recommender_v1/test_recovery_v1/test_recovery_report.json`.
- Saved outputs: `probabilistic_recommender_v1/test_recovery_v1/test_ranked_parquet/`, `test_per_user_metrics_parquet/`, and `test_candidate_probabilities_parquet/`.
- Baseline metrics/method: `shared_audience_baseline_v1/shared_audience_evaluation_metrics.csv`, `shared_audience_baseline_v1/methodology.txt`.

## Evidence limits

This folder contains verified research outputs and technical documentation, but no final IEEE paper, slide deck, or distinct technical logbook. No charts or graph-image artifacts were found here. Prepare those deliverables from the cited artifacts; do not copy large Parquet datasets. Results support a positive descriptive comparison on this split, not a causal explanation, statistical-significance claim, or calibrated-probability claim.
