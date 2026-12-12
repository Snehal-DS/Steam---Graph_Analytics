# B1 — Formula Audit

**Status:** Reference equations transcribed from the supplied papers. Project adaptations are labelled separately. Controversy implementation is still pending team approval.

## 1. Wan and Sam: review controversy

The supplied original paper gives the following controversy expression:

\[
C_{jt}=1-p_{jt}^{p_{jt}}(1-p_{jt})^{1-p_{jt}}
\]

where \(p_{jt}\) is the positive-review proportion for game \(j\) during period \(t\), with Laplace correction. The input is binary positive/negative review sentiment.

### Interpretation and bounds

- If positive and negative reviews are balanced, \(p=0.5\), and controversy reaches its maximum, \(C=0.5\).
- If reviews are entirely one-sided, the limiting value is 0.
- The theoretical range is \([0,0.5]\).
- A high value means the positive/negative split is more balanced. It does not mean that the review sentiment is negative.
- The source's count-level Laplace-correction formula is not unambiguously specified in the extracted definition. Do not attribute one exact additive correction to the paper without further source evidence.

### Proposed operationalization — not approved

One possible count-level implementation is add-one smoothing:

\[
\tilde p_{jt}=\frac{P_{jt}+1}{P_{jt}+N_{jt}+2}
\]

where \(P_{jt}\) and \(N_{jt}\) are positive and negative review counts. This is equivalent to a Beta(1,1) prior on a binomial proportion. It is a reasonable project option, but the team must decide whether it is faithful enough to the reference paper and document it as an operationalization.

Example values using this proposed add-one rule:

| Positive | Negative | Smoothed proportion | Controversy |
|---:|---:|---:|---:|
| 50 | 50 | 0.500000 | 0.500000 |
| 90 | 10 | 0.892157 | 0.289639 |
| 100 | 0 | 0.990196 | 0.053608 |

Without smoothing, a game with zero negative reviews would produce a boundary expression involving \(0^0\). Smoothing avoids the undefined numerical form, but it is still a methodological choice.

### Required approval record

Before populating the L3 `controversy` column, the team should record:

1. Whether to use the proposed add-one correction or another source-supported implementation.
2. Whether to exclude months with zero total reviews.
3. Minimum monthly review-count threshold, if any.
4. Whether to preserve monthly values only or calculate a multi-month rolling measure.
5. How to treat a missing review month. Do not set it to zero controversy automatically.
6. Whether the analysis is descriptive only or used as a feature in a prediction model.

No code in this package populates controversy. The current reported L3 aggregate has 492,393 rows and every controversy value is NULL.

## 2. SCGRec: Equation 1 shared-audience / co-purchase relation

The original SCGRec paper defines:

\[
c_{ij}=\frac{|U_i\cap U_j|}{|U_i|+|U_j|}
\]

where:

- \(U_i\): users who engaged with game \(i\), under the source paper's engagement definition.
- \(U_j\): users who engaged with game \(j\).
- \(|U_i\cap U_j|\): users common to both games.
- \(|U_i|\), \(|U_j|\): user counts for the two games.

The score is symmetric, non-negative and at most 0.5. It equals zero when no users overlap. If the two user sets are identical and non-empty, the score is 0.5.

### Distinguish it from the Dice coefficient

\[
D_{ij}=\frac{2|U_i\cap U_j|}{|U_i|+|U_j|}=2c_{ij}
\]

The Dice coefficient is exactly twice the SCGRec Equation-1 expression. Do not substitute Dice while labelling it Equation 1.

Numerical example: suppose game \(i\) has 100 users, game \(j\) has 80 users and 20 users are common.

\[
c_{ij}=\frac{20}{100+80}=0.111111
\]

\[
D_{ij}=\frac{2\cdot20}{180}=0.222222
\]

Student A's recorded baseline uses the first formula. It is a baseline inspired by one SCGRec equation, not a reproduction of the whole SCGRec network.

## 3. SCGRec: co-dwelling relation

The reference paper also gives:

\[
d_{ij}=\exp\left(-\frac{|t_i-t_j|}{T}\right)
\]

where \(t_i\) and \(t_j\) represent average dwelling times for users who co-purchased the relevant games, and \(T\) is a normalization constant. The score decreases as the absolute difference between average dwelling times grows.

Do not calculate this from the supplied L1 table without checking the meaning and units of `play_time`, the construction of the per-game averages, treatment of 34,217,745 missing values and the definition of \(T\). L1 playtime is not a calendar timestamp.

## 4. Formula status register

| Formula | Source status | Project status |
|---|---|---|
| Wan & Sam controversy | Printed equation verified from supplied paper; exact count-level Laplace correction not settled | NULL; no calculation approved |
| SCGRec Equation 1 | Verified | Implemented by Student A as shared-audience baseline |
| Dice coefficient | Standard comparison formula; exactly twice SCGRec Eq. 1 | Not used as Eq. 1 |
| SCGRec co-dwelling | Printed equation verified | Not implemented; playtime coverage and operational details need review |
| Community-constrained weighted-neighbour score | New project proposal in this package | Disabled pending team approval and execution |

## References

- Wan and Sam, “From praise to polarization: the role of controversial reviews in shaping consumer behavior in the PC game market,” DOI: https://doi.org/10.1057/s41270-024-00359-2.
- Yang et al., “Large-scale Personalized Video Game Recommendation via Social-aware Contextualized Graph Neural Network,” WWW 2022, DOI: https://doi.org/10.1145/3485447.3512273.
