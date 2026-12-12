# B4 — Review Controversy Method

## 1. Current review source (L3)

**Dataset:** Steam Games Metadata and Player Reviews (2020–2024), Version 2.  
**Author:** Hisham Abdelqader.  
**DOI:** `10.17632/jxy85cr3th.2`.  
**Source page:** https://data.mendeley.com/datasets/jxy85cr3th/2.  
**Recorded licence:** CC BY 4.0 in Student A's work log; retain the dataset page and licence text as provenance evidence.

The ingested L3 review dataset contains 31,119,047 rows from 2020–2024, across 23,107 AppIDs. The monthly aggregate contains 492,393 game-month rows.

## 2. Monthly aggregate fields

| Field | Meaning |
|---|---|
| `app_id` | Steam AppID |
| `period` | Month as `YYYY-MM` |
| `positive_count` | Recommended reviews in the month |
| `negative_count` | Not Recommended reviews in the month |
| `total_reviews` | Positive plus negative counts |
| `positive_review_share` | Positive count / total positive and negative count |
| `controversy` | Currently NULL for all rows |

The recorded positive review share is:

\[
PositiveShare_{jt}=\frac{P_{jt}}{P_{jt}+N_{jt}}
\]

Do not assume the review `user` string matches the SCGRec numeric `user_id`. They are different key systems.

## 3. Controversy equation and pending operational choice

Wan and Sam's supplied paper defines:

\[
C_{jt}=1-p_{jt}^{p_{jt}}(1-p_{jt})^{1-p_{jt}}
\]

The paper describes \(p_{jt}\) as the positive review proportion with Laplace correction. The exact additive count-level correction is not fully specified in the available formula text. One candidate is:

\[
\tilde p_{jt}=\frac{P_{jt}+1}{P_{jt}+N_{jt}+2}
\]

This is a proposed Beta(1,1) smoothing implementation. It must not be described as the only exact implementation required by the paper. See `B1_Formula_Audit.md` and obtain team approval before populating any value.

## 4. Current integration constraint

The corrected AppID comparison reports:

| Comparison | Shared AppIDs |
|---|---:|
| L1 interactions vs L2 metadata | 2,238 |
| L1 interactions vs L3 reviews | 2 |
| L2 metadata vs L3 reviews | 2 |
| All three layers | 2 |

The Mendeley review layer cannot broadly enrich the SCGRec recommendation graph. A two-game matched subset is not a defensible broad controversy-aware recommendation experiment.

L3 can still support a separate review-side descriptive analysis. It can examine controversy distribution by month and related review-side variables, subject to the formula decision and source limitations. It cannot be used to claim a broad joined L1/L2 recommendation result.

## 5. Possible new aligned source: Steam review API

Steam's official `IUserReviewsService/GetAppReviews` endpoint can return review text, positive/negative vote, creation timestamp, author SteamID and other review metadata for a specified AppID. It supports date-range filters and cursor-based paging; unauthenticated public requests have lower rate limits and can receive HTTP 429 responses. Official documentation: https://partner.steamgames.com/doc/webapi/IUserReviewsService.

This is a potential acquisition route for reviews of the exact L1/L2 AppIDs. It is not yet collected or validated. Before adopting it, pilot a sample and record:

1. Number of L1/L2 AppIDs queried and how many return reviews.
2. Review counts and date coverage per AppID.
3. Pagination completeness and rate-limit behaviour.
4. Duplicate review IDs and repeated/updated reviews.
5. Whether current review votes/text represent historical state or changed since creation.
6. How author self-selection affects representativeness.
7. Data storage/reuse conditions and citation requirements.
8. Whether review data is available before each recommendation prediction point.

### Temporal caveat

AppID alignment does not itself solve temporal leakage. The L1 SCGRec interaction rows contain `play_time`, not calendar timestamps. The review API contains creation and update timestamps, but without timestamped L1 user-game interactions the team cannot prove that a review feature predates the held-out recommendation event in the existing L1 evaluation design.

A different, more internally time-aligned study could use review author SteamIDs and review creation timestamps as its own reviewer-game interaction graph. However, this would be a change of dataset and research population: it represents people who write reviews, not all players. It also needs careful treatment of review updates and current sentiment. Instructor approval would be required before changing the experiment in this way.

## 6. Decision rule

Do not calculate controversy until the team chooses the formula implementation. Do not integrate review controversy into the current recommender until both entity alignment and temporal alignment are demonstrated. Until then, leave the source `controversy` values NULL.
