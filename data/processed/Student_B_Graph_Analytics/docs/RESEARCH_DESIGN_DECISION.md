# Research Design Decision Checkpoint

## What is established

### Current presentation evidence (6 December 2026)

- GraphFrames analytics are complete for the metadata graph, directed behavioral graph, and reciprocal behavioral graph. Exact graph findings and output paths are in `reports/experiments/presentation_evidence_summary.md`.
- Held-out split IDs are authoritatively parsed from the first field of each game/time line. `Steam_Graph_Analytics - Data Procss/src/run_shared_audience_baseline.py` reads test IDs explicitly, and `src/prepare_split_time_coverage_report.py` joins game/time rows on the explicit `user_id`. The recovery report verifies 50,000 users and 116,314 interactions for both test and validation, with no game/time key or array-length mismatches. This supports provenance of the existing shared-audience baseline; no new recommendation comparison or tuning was run for the presentation.
- Saved recommendation metrics belong to the Equation-1-based shared-audience baseline, not GraphFrames PageRank/LPA and not a graph-enhanced recommender.
- Fronkon static review counts remain a proposed, separate controversy analysis. The source has only two AppIDs in common with L1/L2/L3, uses cumulative snapshot counts, and cannot be temporally joined to L1 playtime interactions. Formula, fallback policy, and any future integration remain unapproved.

See the presentation evidence summary for timed speaking cues, benchmark values, and recommended live commands.

The professor's feedback asks the team to define a specific gap and integrate review controversy with graph-based recommendation into one testable framework. The current prepared datasets do not support that integration directly.

- L1 and L2 share 2,238 AppIDs.
- L1 and L3 share 2 AppIDs.
- L2 and L3 share 2 AppIDs.
- L1 contains playtime but no calendar timestamp in the prepared interaction schema.
- L3 review records have dates, but review usernames are not SCGRec numeric user IDs.

Therefore, there is no broad current L1/L2/L3 merge. The two-game overlap is not enough for a broad recommendation feature experiment.

## Options

### Option A — Two complementary workstreams using prepared data

1. Main recommender: L1/L2 behavioural graph and GraphFrames recommendation analysis.
2. Separate review analysis: L3 monthly review trends and controversy, after formula approval.

**Advantages:** Lowest technical risk; reuses completed data preparation; Student B can proceed immediately.  
**Disadvantages:** It does not fully meet the professor's preferred integrated controversy-aware recommendation framework. Present it as a documented fallback and ask for instructor approval.

### Option B — Obtain an AppID-aligned review source

Pilot the official Steam review API for the L1/L2 AppIDs. It exposes per-AppID reviews, positive/negative recommendation votes, author SteamIDs and review timestamps. This may solve entity matching. It does not automatically solve historical feature leakage because L1 training interactions have no calendar timestamps. Also consider rate limits, updated review state, reviewer self-selection and data reuse conditions.

**Advantages:** Better chance of an integrated game-level analysis; API provides date fields and common AppIDs.  
**Disadvantages:** Collection and coverage are not yet tested; access and rate limits need pilot measurement; temporal alignment with L1 is still unresolved. A review-author interaction graph would change the target population and need instructor approval.

### Option C — Use the two currently overlapping AppIDs

**Not recommended.** Two games cannot support a reliable broad controversy-aware recommender evaluation. This would preserve a title at the expense of scientific validity.

## Recommended immediate sequence

1. Continue Student B graph construction and GraphFrames compatibility testing using L1/L2 and Student A's graph edges.
2. Run a bounded official Steam API feasibility pilot only after agreeing on a set of test AppIDs and a date range.
3. Measure AppID coverage, review counts, date completeness, pagination behaviour and rate limits.
4. Decide whether a temporal design can connect the review features to the recommender prediction period.
5. Present Option A as the defensible fallback if Option B does not pass the alignment audit.
6. Obtain professor/team approval before changing the research question or populating controversy.

## Decision needed from the team

- Does the team authorize the pilot of the official Steam reviews API as a data-acquisition feasibility test?
- If the API pilot does not solve temporal alignment, is Option A acceptable as a two-workstream fallback?
- Which count-level implementation of the Wan and Sam Laplace correction will be used, if controversy values are calculated?

Do not silently mark these decisions as approved.
