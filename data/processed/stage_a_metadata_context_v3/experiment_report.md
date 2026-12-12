# Stage A v3: Metadata-Context Recommendation Experiment

Status: **COMPLETED**

## Method and validation selection

Formula: `B(u,j)=sum_i w_ij; C(u,j)=sum_i(w_ij*Jw(i,j)); S_alpha(u,j)=B(u,j)+alpha*C(u,j)`
Selected alpha: **0.9**, chosen on validation mean NDCG@20 only.
Validation tie rule: smaller alpha when NDCG@20 ties. Test labels were first used after alpha was frozen.
Typed features: genre and publisher only. Missing metadata uses J=0. Similarity was computed only for existing directed edges.

## Test results

| Metric | Variant A baseline | Metadata context | Change |
|---|---:|---:|---:|
| Precision@10 | 0.0867780000 | 0.0924260000 | +0.0056480000 (improves) |
| Recall@10 | 0.5806404021 | 0.5919947657 | +0.0113543636 (improves) |
| NDCG@10 | 0.4593807543 | 0.4694893686 | +0.0101086143 (improves) |
| Precision@20 | 0.0540780000 | 0.0572510000 | +0.0031730000 (improves) |
| Recall@20 | 0.6570189295 | 0.6745137539 | +0.0174948244 (improves) |
| NDCG@20 | 0.4817538872 | 0.4931184146 | +0.0113645274 (improves) |

All metrics average over the complete 50,000-user test cohort. Recall divides by each user's held-out relevant items after the established train/test overlap exclusion; NDCG uses the same per-user ideal ranking denominator in both arms.

## Candidate and metadata coverage

Test candidate coverage: `{"candidate_count_per_user_min_median_p90_max": [46, 136, 436, 1426], "evaluation_users": 50000, "heldout_target_candidate_coverage": 0.9275919286752126, "heldout_target_pairs": 116313, "heldout_targets_in_candidate_universe": 107891, "user_candidate_coverage": 1.0, "user_target_coverage": 0.94062, "users_with_at_least_20_candidate_coverage": 1.0, "users_with_at_least_20_candidates": 50000, "users_with_at_least_one_candidate": 50000, "users_with_at_least_one_reachable_heldout_target": 47031}`
Test metadata coverage: `{"candidate_pairs": 9836175, "metadata_supported_fraction": 0.8970784883351506, "metadata_supported_pairs": 8823821, "missing_metadata_similarity_value": 0.0, "positive_similarity_fraction": 0.7572719070167011, "positive_similarity_pairs": 7448659}`
Validation candidate coverage: `{"candidate_count_per_user_min_median_p90_max": [46, 136, 436, 1426], "evaluation_users": 50000, "heldout_target_candidate_coverage": 0.9261825747545437, "heldout_target_pairs": 116314, "heldout_targets_in_candidate_universe": 107728, "user_candidate_coverage": 1.0, "user_target_coverage": 0.93896, "users_with_at_least_20_candidate_coverage": 1.0, "users_with_at_least_20_candidates": 50000, "users_with_at_least_one_candidate": 50000, "users_with_at_least_one_reachable_heldout_target": 46948}`
Validation metadata coverage: `{"candidate_pairs": 9836103, "metadata_supported_fraction": 0.8970782432839509, "metadata_supported_pairs": 8823754, "missing_metadata_similarity_value": 0.0, "positive_similarity_fraction": 0.7572711469166193, "positive_similarity_pairs": 7448597}`

## Exact baseline gate and provenance

Alpha-zero exact candidate score gate: `{"candidate_candidate_rows": 9836175, "candidate_only_candidates": 0, "comparison": "all seen-filtered test candidate scores: v8 Variant A B vs S_0", "exact_score_differences": 0, "max_absolute_score_difference": 0.0, "passed": true, "reference_candidate_rows": 9836175, "reference_only_candidates": 0}`
Alpha-zero exact Top-20 gate: `{"candidate_only_ranked_rows": 0, "candidate_rows": 1000000, "comparison": "test Top-20: v8 Variant A vs S_0", "exact_score_differences": 0, "passed": true, "reference_only_ranked_rows": 0, "reference_rows": 1000000}`
Historical saved-artifact comparison: `{"affected_users": 3, "comparison": "approved top-level saved recommendation artifact vs current Variant A reconstruction", "details_path": "C:\\Naa Code\\Code SK SEM 5\\Adv Big Data Tools\\Steam - Graph_Analytics\\data\\processed\\stage_a_metadata_context_v3\\historical_saved_vs_variant_a_mismatches_parquet", "historical_execution_manifest_verified": false, "interpretation": "reconstruction discrepancy only; does not establish historical generator provenance", "substitution_rank_rows": 6}`
The saved recommendation artifact has no verified execution manifest. The six historical substitution rows across three users remain a provenance limitation; historical saved metrics are not treated as paired results.

## Runtime, inputs, and reproduction

Runtime: `{"adaptive_enabled": "true", "driver_bind_address": "127.0.0.1", "driver_host": "127.0.0.1", "driver_memory": "4g", "java_home": "C:\\Program Files\\Eclipse Adoptium\\jdk-17.0.20.101-hotspot", "local_ip": "127.0.0.1", "master": "local[2]", "os": "Windows-11-10.0.26300-SP0", "python": "3.13.7", "shuffle_partitions": 8, "spark": "4.2.0", "spark_home": "C:\\NAACOD~1\\CODESK~1\\ADVBIG~1\\STEAM-~1\\VENV_G~1\\Lib\\SITE-P~1\\pyspark", "spark_temp_path": "C:\\NAACOD~1\\CODESK~1\\ADVBIG~1\\STEAM-~1\\data\\PROCES~1\\STD9FD~1\\LAUNCH~1", "spark_version_expected": "4.2.0"}`
Stage runtimes (seconds): `{"common_candidate_generation_seconds": 161.196, "end_to_end_seconds": 530.5, "input_edge_split_preflight_seconds": 132.308, "metadata_context_edge_scoring_seconds": 6.869, "separate_baseline_and_context_aggregation_seconds": 125.106, "test_baseline_rank_and_metrics_seconds": 4.891, "test_enhanced_rank_and_metrics_seconds": 4.728, "validation_alpha_selection_seconds": 78.647}`
Inputs (resolved paths):

- `behavioral_graph_build_report`: `C:\Naa Code\Code SK SEM 5\Adv Big Data Tools\Steam - Graph_Analytics\data\processed\Student_B_Graph_Analytics\behavioral_graph_v1\behavioral_graph_build_report.json`
- `diagnostic_v4_report`: `C:\Naa Code\Code SK SEM 5\Adv Big Data Tools\Steam - Graph_Analytics\data\processed\baseline_reconstruction_diagnostic_v4\results\diagnostic_report.json`
- `diagnostic_variant_a_mismatch_user_scores`: `C:\Naa Code\Code SK SEM 5\Adv Big Data Tools\Steam - Graph_Analytics\data\processed\baseline_reconstruction_diagnostic_v4\results\A_original_8\all_candidate_scores_for_mismatched_users_parquet`
- `diagnostic_variant_a_top20`: `C:\Naa Code\Code SK SEM 5\Adv Big Data Tools\Steam - Graph_Analytics\data\processed\baseline_reconstruction_diagnostic_v4\results\A_original_8\top20_ranked_parquet`
- `directed_graph_root`: `C:\Naa Code\Code SK SEM 5\Adv Big Data Tools\Steam - Graph_Analytics\data\processed\Student_B_Graph_Analytics\behavioral_graph_v1`
- `l1_parquet`: `C:\Naa Code\Code SK SEM 5\Adv Big Data Tools\Steam - Graph_Analytics\data\processed\scgrec_l1_train_parquet`
- `l2_parquet`: `C:\Naa Code\Code SK SEM 5\Adv Big Data Tools\Steam - Graph_Analytics\data\processed\scgrec_l2_game_metadata_parquet`
- `output_root`: `C:\Naa Code\Code SK SEM 5\Adv Big Data Tools\Steam - Graph_Analytics\data\processed`
- `project_config`: `C:\Naa Code\Code SK SEM 5\Adv Big Data Tools\Steam - Graph_Analytics\config\project_config.json`
- `saved_baseline_recommendations`: `C:\Naa Code\Code SK SEM 5\Adv Big Data Tools\Steam - Graph_Analytics\data\processed\shared_audience_baseline_v1\user_recommendations_parquet`
- `shared_audience_edges`: `C:\Naa Code\Code SK SEM 5\Adv Big Data Tools\Steam - Graph_Analytics\data\processed\shared_audience_baseline_v1\top_shared_audience_game_pairs_parquet`
- `test_game`: `C:\Naa Code\Code SK SEM 5\Adv Big Data Tools\Steam - Graph_Analytics\data\external\scgrec\steam_data\test_data\test_game.txt`
- `test_time`: `C:\Naa Code\Code SK SEM 5\Adv Big Data Tools\Steam - Graph_Analytics\data\external\scgrec\steam_data\test_data\test_time.txt`
- `validation_game`: `C:\Naa Code\Code SK SEM 5\Adv Big Data Tools\Steam - Graph_Analytics\data\external\scgrec\steam_data\valid_data\valid_game.txt`
- `validation_time`: `C:\Naa Code\Code SK SEM 5\Adv Big Data Tools\Steam - Graph_Analytics\data\external\scgrec\steam_data\valid_data\valid_time.txt`
- `variant_a_v8_report`: `C:\Naa Code\Code SK SEM 5\Adv Big Data Tools\Steam - Graph_Analytics\data\processed\stage_a_variant_a_equivalence_v8\run_report.json`
- `variant_a_v8_scores`: `C:\Naa Code\Code SK SEM 5\Adv Big Data Tools\Steam - Graph_Analytics\data\processed\stage_a_variant_a_equivalence_v8\variant_a_eligible_candidate_scores_parquet`
- `variant_a_v8_top20`: `C:\Naa Code\Code SK SEM 5\Adv Big Data Tools\Steam - Graph_Analytics\data\processed\stage_a_variant_a_equivalence_v8\variant_a_top20_parquet`

Reproduce from the project root in PowerShell using the dedicated environment, with the output directory absent:

```powershell
$env:SPARK_LOCAL_IP='127.0.0.1'
.venv_graphframes\Scripts\python.exe src/run_stage_a_metadata_context_recommender_v3.py --config config/stage_a_metadata_context_v3.json
```

Execution is local[2]; this experiment does not measure cluster scalability. Fronkon controversy is excluded, and behavioral LPA remains secondary.
