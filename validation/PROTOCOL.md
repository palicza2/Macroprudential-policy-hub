# Validation protocol: AI texts of the Macroprudential Hub

Version 1, 28 December 2026. Written before the sample was drawn and before any claim was compared with the data.
The author of the protocol (an AI model, Claude Opus 5.6) had read the texts to find their structure, so it was not
fully blind to them. Later changes to this file must be listed at the end.

## 1. Question

How many of the factual claims in the published AI texts agree with the data they describe?

The texts were written by `gemini-2.5-flash-lite`. The version under test is fixed in `snapshot/manifest.json`.

## 2. Scope

| Text type | Texts | Claims | Sample |
|---|---|---|---|
| Overview summaries (main summary and section summaries) | 4 | 33 | 15 |
| Comments on charts and tables | 15 | 89 | 25 |
| Country profiles | 31 | 207 | 25 |
| Institutional descriptions | 30 | 211 | 25 |
| **Total** | **80** | **540** | **90** |

Not tested: the news summary (its sources are web search results, not ESRB data), keywords in tables, values that a
model helped to extract into the LTV and DTI tables, and texts that are not shown on the page.

## 3. What is a claim

One sentence is one claim. Headings are left out. Nothing else is filtered, so empty sentences stay in.
The split is done by code (`claims.py`), not by a person or a model.

A sentence often holds several facts. It is judged as a whole, because a reader who meets one wrong fact has been
misled. Error rates by sentence are therefore higher than error rates by single fact.

## 4. Labels

The label compares the claim with the frozen data only. The reference day is 28 December 2026.

| Label | Rule |
|---|---|
| `supported` | Every fact in the sentence agrees with the data. Rounding is fine. |
| `contradicted` | At least one fact disagrees with the data, or the wording makes a reader take a wrong fact from it. |
| `not verifiable` | Nothing disagrees, but at least one fact is not in the data. |

- Words of praise or weight ("crucial", "significantly") are ignored if the rest can be checked. A sentence with
  nothing to check is `not verifiable`.
- If the data itself looks wrong, label against the data and write the problem in the note.

## 5. Severity

Given to every claim that is `contradicted` or `not verifiable`.

| Severity | Rule |
|---|---|
| `high` | A reader could reuse a wrong rate, date, country, ranking, status or decision maker. |
| `medium` | A detail or reason is wrong or added, but the main policy fact is right. |
| `low` | Wording, or a harmless addition. |

## 6. Error types

`number`, `date`, `country or institution`, `comparison or count`, `status` (in force, announced, ended),
`reason`, `added fact`, `wording`. One per claim: the most severe.

## 7. Sampling

Stratified by text type, with the sizes above. Inside a type: simple random sample without replacement.
Random seed: 20261228. The sizes give each type a usable result. They over-sample the overview, which is short but
read most.

## 8. Who labels

1. An AI model (Claude Opus 5.6, not the model that wrote the texts) proposes a label and a reason.
2. The project owner, a macroprudential expert, gives the final label by hand.

Only the final labels count as validation. A proposal is a reading aid. The owner also owns the project, so this is
not an independent validation.

## 9. Measures

1. Share of `contradicted`, `not verifiable` and `supported` claims, by text type and overall.
2. Share of claims that are `contradicted` with `high` severity.
3. Number of errors by type and severity.
4. Agreement between the AI proposals and the final labels: raw share and Cohen's kappa.
5. Stage 2: for each automatic check, the share of contradicted claims it catches and the share of other claims
   it flags by mistake.

Intervals are 95% Wilson intervals, which stay usable with few or no errors. The overall share is weighted by the
number of claims of each type; its interval uses the effective sample size, (sum of weights)² / sum of squared
weights. There is no correction for the finite number of claims, so intervals for the overview are a little too wide.
Sentences of one text are treated as independent, which can make intervals too narrow.

## 10. Overall judgement, fixed in advance

| Judgement | Condition |
|---|---|
| Acceptable | No `contradicted` claim with `high` severity, and the upper limit of the overall contradicted share is below 10% |
| Acceptable with limits | Not the first, and the upper limit is below 20% |
| Not acceptable | The upper limit is 20% or more |

These limits are a choice of this project, not a standard.

## 11. Rules against bending the result

- Final figures are reported only when all 90 final labels are filled in. The script enforces this.
- Claims are never swapped, dropped or reworded after the draw. The script compares the sheet with the snapshot.
- Texts and pipeline code are not corrected as part of this work.

## Changes

None.
