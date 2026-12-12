# Shared-audience baseline reconstruction diagnostic

> **Provenance limitation:** The historical saved recommendation artifact has no verified execution manifest. This experiment used the approved workspace top-level L1, test, saved edge, and saved recommendation paths. It tests reconstruction consistency only; it does not establish that these inputs or the currently available source generated the historical saved recommendations.

## Result

All three controlled variants completed. Neither recommendation metrics nor metadata/context scoring was run.

| Variant | Edge source | Shuffle partitions | Edge check | Top-20 substitutions vs saved | Affected users |
|---|---|---:|---|---:|---:|
| A | Edges regenerated with a diagnostic copy of original baseline transforms | 8 | Exact pass | 6 rows | 3 |
| B | Same edge-generation and scoring transformations as A | 16 | Exact pass | 6 rows | 3 |
| C | Existing directed GraphFrames edge table; Stage A preflight baseline aggregation | 16 | Exact pass | 10 rows | 5 |

A and B produced exactly the same 9,836,175 seen-filtered candidate scores and the same ranked output. C produced exactly the same user histories and candidate-key sets, but its baseline aggregation yielded exact score changes on 1,425,463 of 9,836,175 common candidates (maximum absolute difference `7.105427357601002e-15`). A/B scores were exactly equal across all common candidates.

## Every saved-to-regenerated rank substitution

`Saved AppID → regenerated AppID` is shown for each user/rank. A and B have the same six rows; C has the same first four rows below plus six additional rank rows.

| Variant(s) | User ID | Rank | Saved → regenerated |
|---|---|---:|---|
| A, B, C | `76561198011181634` | 15 | 31120 → 31110 |
| A, B, C | `76561198011181634` | 16 | 31110 → 31120 |
| A, B, C | `76561198024021870` | 8 | 31110 → 31120 |
| A, B, C | `76561198024021870` | 9 | 31120 → 31110 |
| A, B | `76561198035384730` | 12 | 31120 → 31110 |
| A, B | `76561198035384730` | 13 | 31110 → 31120 |
| C | `76561198031040662` | 4 | 31120 → 31110 |
| C | `76561198031040662` | 5 | 31110 → 31120 |
| C | `76561198034814358` | 5 | 31110 → 31120 |
| C | `76561198034814358` | 6 | 31120 → 31110 |
| C | `76561198037750005` | 7 | 31120 → 31110 |
| C | `76561198037750005` | 8 | 31110 → 31120 |

Every change is a two-item swap within the same user. Exact unrounded competing scores for all six affected users are in `candidate_pair_scores_all_mismatch_users.json`; every user’s full candidate score rows are in the variant-specific `all_candidate_scores_for_mismatched_users_parquet` outputs.

## Scoring and ranking evidence

The repeated items are AppIDs **31110** and **31120**. Across the mismatches, their scores are equal or differ by only about `2.22e-16` in the saved artifact and reconstructed variants. Examples:

- User `76561198011181634`: saved scores are `31120=1.1642758581467525`, `31110=1.1642758581467523`; A/B/C score both at `1.1642758581467523`, so the current AppID ascending tie-break puts 31110 first.
- User `76561198024021870`: saved scores tie at `1.3897612311675607`, so saved ordering puts lower AppID 31110 first. A/B/C score 31120 at `1.3897612311675607` and 31110 at `1.3897612311675605`, which puts 31120 first.
- User `76561198035384730`: saved ranks 31120 above 31110 by `2.22e-16`; A/B reverse the two scores by the same tiny scale. C reproduces the saved order for this user.
- For C-only users, C changes the order for `76561198031040662`, `76561198034814358`, and `76561198037750005` by similarly tiny score changes. A/B match the saved ordering for those users.

The implemented ranking rule in both code paths is score descending, then AppID ascending. Observed swaps follow the tiny score changes or, on exact ties, that AppID tie-break. No evidence points to a different tie-break rule.

The changes occur at ranks 4–16, not near the Top-20 cutoff. Current rank-20 minus rank-21 score margins were:

| Variant | User | Rank-20 score | Rank-21 score | Margin |
|---|---|---:|---:|---:|
| A, B, C | `76561198011181634` | 1.1507610870169502 | 1.1446078596757970 | 0.006153227341153311 |
| A, B, C | `76561198024021870` | 0.7907384614655631 | 0.7898402184818606 | 0.0008982429837025574 |
| A, B | `76561198035384730` | 1.3261207730891260 | 1.3171441459487696 | 0.008976627140356408 |
| C | `76561198031040662` | 0.6302100307157497 | 0.6119028088966358 | 0.018307221819113817 |
| C | `76561198034814358` | 0.4126685354873485 | 0.4101616855163558 | 0.0025068499709927083 |
| C | `76561198037750005` | 1.2553636267344728 | 1.2441467992085793 | 0.01121682752589348 |

The saved artifact stores only Top-20 rows, so saved rank-21 scores are unavailable. Saved rank-20 scores are retained with current rank-20/21 scores in each variant’s cutoff output.

## Inputs and exactness checks

- L1 schema: `user_id:string, app_id:int, play_time:bigint`; **95,208,806** rows, **3,908,744** distinct users, **2,675** distinct games.
- Test files: **116,314** raw user-game pairs, **50,000** users; the original parser excluded the known overlapping pair `(76561197973222695, 220)`, leaving **116,313**. The keyed game/time parser found zero unmatched users, duplicate user lines, or array-length mismatches. Both parsers produced exactly equal raw user sets and game pairs.
- Saved edge table: **125,062** directed rows. A and B each regenerated **125,062** rows from **100,302** sampled users, **2,436,484** sampled interactions, and **2,172,071** undirected pair rows before directed Top-50 selection. For both A and B: zero duplicate pairs, missing/extra pairs, shared-user differences, weight differences, or neighbor-rank differences. Maximum absolute weight difference was zero.
- Existing Stage A directed graph edge table matched the saved edge table exactly on pair set, weights, ranks, duplicate count, and row count.
- All variants had the same **986,490** distinct user-game history rows across 50,000 users; **10,746,714** candidate pairs before seen filtering; and **9,836,175** afterward. The candidate key sets matched exactly across all pairs of variants. Every user had candidates: pre-filter counts per user min/median/p95/max = **51/144/639/2,147**, post-filter = **46/136/575/1,426**.
- Each variant wrote **1,000,000** Top-20 rows and **1,250,000** Top-25 rows. Each rank had 50,000 rows. Verified Top-20/Top-25, mismatch, cutoff, and per-user candidate-count outputs had zero nulls in their recorded columns.

## Cause assessment

**Best-supported mechanism: floating-point reduction/aggregation-plan sensitivity. Confidence: medium for the mechanism; low for attributing the historical artifact specifically.** Candidate histories, edge rows, candidate pairs, seen filtering, and ranking rules were held equal in the reconstruction. A and B were exactly identical despite changing shuffle partitions from 8 to 16, so partition count alone did not reproduce the discrepancy here. C’s Stage A preflight aggregation adds auxiliary sums alongside the baseline sum; it differed from A/B on 1,425,463 candidate scores by at most `7.11e-15`, consistent with floating-point summation-order or physical-plan differences. The rank swaps are only among near-equal scores.

Within this reconstruction there is no evidence of differences in L1 rows, parsed test IDs/game pairs, histories, edge candidates, duplicate handling, seen filtering, or candidate universes. However, the saved recommendation artifact has no verified run manifest or historical input checksums. The available original script derives paths from its nested source directory, whose corresponding nested L1/test paths are absent; therefore A/B are diagnostic copies run on the explicitly approved top-level inputs. Historical input, config, and execution provenance cannot be established, so input differences or other historical execution settings cannot be ruled out as contributors.

## Runtime and limitations

- A edge generation: **41.051 s**; candidate materialization: **46.711 s**.
- B edge generation: **46.926 s**; candidate materialization: **25.235 s**.
- C candidate materialization: **107.645 s**.

These are local `local[2]` measurements from one sequential run, not a controlled performance benchmark. The A/B materialization timer begins after original score aggregation, while C’s timer includes Stage A score aggregation, so those candidate timings are not directly comparable. Spark: **4.2.0**, Python **3.13.7**, Java **17**, 4 GB driver, adaptive execution enabled. No cluster scalability claim is supported.

## Reproduction and output paths

The successful command was:

```powershell
& '.venv_graphframes/Scripts/python.exe' 'data/processed/baseline_reconstruction_diagnostic_v4/run_diagnostic.py'
```

It ran with elevated execution because the sandbox blocked Spark’s local JVM gateway socket. The runner refuses to write if its `results` directory already exists. To repeat, copy `run_diagnostic.py` and `diagnostic_config.json` into a fresh `baseline_reconstruction_diagnostic_vN` directory, verify the new `results` path is absent, and run the corresponding script path with the same environment.

Primary output directory: `data/processed/baseline_reconstruction_diagnostic_v4/results/`.

- `diagnostic_report.json`: source/input manifests, schemas, runtime, exact edge checks, candidate set/score comparisons, every mismatch and cutoff margin.
- `diagnostic.log`: execution log.
- `A_original_8/`, `B_original_16/`, `C_stage_a_preflight_16/`: Top-20/Top-25, mismatch details, candidate counts, histories, candidate pair sets, regenerated edges where applicable, per-mismatch-user candidate scores, and cutoff margins.
- `postrun_verification.json`: output schemas, row/null checks, user candidate distributions, and edge/candidate comparison summaries.
- `candidate_pair_scores_all_mismatch_users.json`: saved and A/B/C exact scores/ranks for AppIDs 31110 and 31120 for every affected user.

Earlier setup attempts `baseline_reconstruction_diagnostic_v1` through `_v3` were preserved and are not result runs; v4 is the completed run. No correction or Stage A work was performed.
