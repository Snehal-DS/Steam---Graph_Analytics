# B5 — Recommendation Evaluation

## 1. Existing Student A baselines

### Global popularity

Ranks games by number of training interactions and returns the same ordered list to every user. It does not filter games already played by each user.

| Metric | @10 | @20 |
|---|---:|---:|
| Precision | 0.036138 | 0.029219 |
| Recall | 0.278240 | 0.416830 |
| NDCG | 0.136709 | 0.175027 |

### Equation-1-based shared-audience baseline

Uses the SCGRec co-purchase relation score:

\[
c_{ij}=\frac{|U_i\cap U_j|}{|U_i|+|U_j|}
\]

It builds bidirectional game-game relationships, retains up to 50 related games per source game and scores candidate games by summing relationship scores from a test user's training-game history. Previously played games are filtered.

| Metric | @10 | @20 |
|---|---:|---:|
| Precision | 0.086778 | 0.054078 |
| Recall | 0.580640 | 0.657019 |
| NDCG | 0.459381 | 0.481754 |

The relation graph was built using a deterministic sample of 100,302 users and 2,436,484 interactions. Test users' history was taken from the full L1 training dataset. These facts must be disclosed.

## 2. Fair-comparison issues

The current popularity baseline does not exclude already-played games, whereas the shared-audience baseline does. This changes the candidate set and recommendation task. Therefore, the existing metric table is useful as a descriptive comparison of the recorded implementations, but it is not a fully controlled model comparison.

Other evaluation details:

- Test split: 50,000 users and 116,314 original test interactions.
- One train/test overlapping user-game pair was excluded from evaluation. Raw source files were not modified.
- Precision divides by fixed K even when fewer than K recommendations are available.
- Shared-audience co-occurrence is based on a sample, while test-user histories use full training interactions.
- The DataFrame/SQL benchmark used three measured local runs after warm-up. The medians are close and should not be used to claim a general performance advantage.

## 3. Student B graph recommendation proposal

The included `run_graph_recommendation_extension.py` implements a **community-constrained weighted-neighbour ranking** as a proposed extension:

\[
score(u,j)=\sum_{i\in H_u}w_{ij}\;\mathbb{1}[community(i)=community(j)]
\]

where:

- \(H_u\) is user \(u\)'s L1 training-game history.
- \(w_{ij}\) is the verified shared-audience edge weight from game \(i\) to candidate game \(j\).
- `community(.)` is the Label Propagation community label from Graph 2.
- Candidates already in the user's training history are removed before ranking.

This method combines the sampled shared-audience edge weights with LPA communities. It is a project-defined method, not a formula from SCGRec or Wan and Sam. It is disabled in the example config until the team approves the method and its interpretation.

### Required inputs

- Verified `behavioral_graph_v1/edges_parquet` with `src`, `dst`, `weight`, `src_app_id`, `dst_app_id`.
- Verified `behavioral_analytics_v1/label_propagation_parquet` with `id`, `label`.
- L1 training Parquet with `user_id`, `app_id`.
- A verified test-interaction Parquet with `user_id`, `app_id`.
- Reciprocal edges, if the chosen neighbourhood interpretation requires an undirected relationship.

The original raw `test_game.txt` format and positional user mapping were not included in the handover. Do not construct the test Parquet by guessing. Inspect Student A's parser or ask for the test split materialization.

## 4. Evaluation rules for a defensible comparison

Before comparing models, align:

1. Exactly the same test users and held-out user-game pairs.
2. The same train/test overlap exclusion rule.
3. The same seen-item filtering policy.
4. The same relevant-item definition.
5. The same K values (at least 10 and 20; K=5 may be added if the report includes it).
6. The same fixed-K Precision denominator.
7. The same NDCG discount and ideal-DCG denominator.
8. The same candidate catalogue or explicit candidate-coverage disclosure.

The current Student A popularity metric is not directly comparable until a seen-item-filtered popularity result is computed on the same test split. Reuse the existing run where appropriate, but do not silently present the old metric as a controlled baseline.

## 5. Metrics

For user \(u\), fixed-K Precision is:

\[
Precision@K(u)=\frac{|R_u^K\cap T_u|}{K}
\]

Recall is:

\[
Recall@K(u)=\frac{|R_u^K\cap T_u|}{|T_u|}
\]

NDCG is:

\[
NDCG@K(u)=\frac{DCG@K(u)}{IDCG@K(u)}
\]

where ranked relevant items contribute \(1/\log_2(rank+1)\). Average user-level values across the same set of test users. Also report recommendation coverage: the proportion of test users receiving at least one recommendation and the proportion receiving K recommendations.

## 6. Ablations and interpretation

If the extension runs and time permits, compare:

- Weighted-neighbour ranking without LPA community restriction.
- Same ranking with LPA restriction.
- Different LPA iteration counts, fixed before comparison.
- Optional unweighted edge score, if approved and clearly identified as an ablation.

These should be run on the same split with the same filtering and ranking rules. Do not tune parameters on the test outcomes. Use validation data or a predeclared parameter setting.

## 7. Claims to avoid

- Do not call the extension a full SCGRec reproduction.
- Do not claim that a higher graph score proves better generalization without a controlled comparison.
- Do not add L3 review controversy to L1/L2 recommendations without aligned AppIDs and temporal validity.
- Do not compare PageRank node centrality directly with Precision/Recall as though they were the same task.
- Do not claim that ordinary global PageRank is personalized recommendation.
