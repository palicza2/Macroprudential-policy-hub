# Validation report: AI texts of the Macroprudential Hub

> **PROVISIONAL.** All figures below come from labels proposed by an AI model (Claude Opus 5.6). No person has checked them. An AI proposal is not validation, so do not quote these figures as results.

| | |
|---|---|
| Object | AI texts on https://map-hub.paliczek.hu, written by `gemini-2.5-flash-lite` |
| Version tested | Commit `1242d40`, published 2026-12-28 |
| Method | 90 claims, stratified random sample, compared with the frozen ESRB data |
| Report drafted by | Claude Opus 5.6, an AI model |
| Final labels by | The project owner, a macroprudential expert |

## 1. Summary

Provisional: 6 of 90 sampled claims contradict the data and 1 cannot be checked. Weighted to all 540 claims, 4.8% are contradicted (95% interval 1.8% to 12.2%). 4 errors have high severity.

Judgement under the limits fixed in the protocol: If the proposals were confirmed: **Acceptable with limits**.

The highest contradicted share is in comments on charts and tables: 5 of 25. Section 7 lists further findings; some errors start in the tables given to the model, not in its writing.

## 2. Purpose and scope

The page publishes texts that no person reads before they go online. This report measures how many of their factual
claims agree with the data. It tests the texts, not the ESRB data and not the way the pipeline reads the ESRB files.

In scope are the texts a visitor can read: overview summaries (4), comments on charts and tables (15), country
profiles (31) and institutional descriptions (30). Out of scope are the news summary, AI keywords in tables, and
values that a model helped to extract into the LTV and DTI tables.

The texts will change after this snapshot. A check that compares numbers in the texts with their input, and a better
text on CCyB decisions, are being built in parallel. The results describe commit `1242d40` only.

## 3. How the texts are made

The build turns ESRB files into tables and gives extracts of them to the model. The comments on charts come first.
The section summaries are written from these comments, and the main summary from the section summaries, so an error
can travel upwards. Country profiles and institutional descriptions are written country by country.

These checks run in the build of the tested version:

- The build stops if a main text is missing or a text failed.
- If a country profile denies a systemic risk buffer that is in force, the text is replaced by the plain figures.
- A quote that supports an extracted DTI or LTV value must be present in the ESRB description. This check covers
  tables, not the texts tested here.

A second pass in which the same model checks its own claims exists in the code but is off by default. An earlier
confidence score, given by the model to its own texts, was removed because it was always 100%.

## 4. Data

The folder `snapshot/` holds the texts as they were on the page and the tables they describe, with SHA-256 hashes.
The reference day is 28 December 2026. The buffer totals were worked out again for this validation, not copied from
the pipeline. Institutional facts are compared with the project's own data file, which has no entry for the
United Kingdom.

## 5. Method

The rules are in [PROTOCOL.md](PROTOCOL.md). They were committed before the sample was drawn.

- **Claim:** one sentence. The 80 texts have 540 claims.
- **Sample:** 90 claims, random inside each text type, seed 20261228.
- **Labels:** supported, contradicted, or not verifiable with the data. One wrong fact makes the sentence contradicted.
- **Severity:** high for a wrong rate, date, country, ranking, status or decision maker; medium for a wrong or added
  detail; low for wording.
- **Labelling:** an AI model from another company than the writer of the texts proposed labels. The owner decides.
- **Intervals:** 95% Wilson intervals. The overall share is weighted by the number of claims of each type. Because of
  the weights, the 90 claims carry as much information as about 75 drawn evenly.

## 6. Results

Share of claims, with 95% intervals:

| Text type | Claims checked | Supported | Contradicted | Not verifiable |
| --- | --- | --- | --- | --- |
| Overview summaries | 15 | 100.0% (79.6% to 100.0%) | 0.0% (0.0% to 20.4%) | 0.0% (0.0% to 20.4%) |
| Comments on charts and tables | 25 | 80.0% (60.9% to 91.1%) | 20.0% (8.9% to 39.1%) | 0.0% (0.0% to 13.3%) |
| Country profiles | 25 | 96.0% (80.5% to 99.3%) | 4.0% (0.7% to 19.5%) | 0.0% (0.0% to 13.3%) |
| Institutional descriptions | 25 | 96.0% (80.5% to 99.3%) | 0.0% (0.0% to 13.3%) | 4.0% (0.7% to 19.5%) |
| **All, weighted** | 90 | 93.6% (85.7% to 97.3%) | 4.8% (1.8% to 12.2%) | 1.6% (0.3% to 7.5%) |

Contradicted claims with high severity, all types weighted: 3.5% (1.1% to 10.4%).

### Errors by type and severity

| Error type | High | Medium | Low | All |
| --- | --- | --- | --- | --- |
| number | 2 | 0 | 0 | 2 |
| date | 1 | 0 | 0 | 1 |
| status | 1 | 1 | 0 | 2 |
| added fact | 0 | 0 | 1 | 1 |
| wording | 0 | 1 | 0 | 1 |

### Errors found in the sample

| Claim | What the text says | Label | Severity | Type | Why |
| --- | --- | --- | --- | --- | --- |
| `syrb_sectoral_analysis.2` | Several countries target real estate exposures, with Portugal applying a 4% rate for Residential Real Estate (RRE) since November 17, 2025, and Lithuania a 2% rate for RRE since October 9, 2024. | contradicted | high | date | Rates agree, start dates do not. Portugal has had 4% since 1 October 2024 and Lithuania 2% since 1 July 2022. The dates in the text are those of later decisions that kept the rate. |
| `ltv_analysis.1` | In December 2026, LTV limits for first-time buyers (FTB) and owner-occupiers (OOO) varied across countries, with Denmark at 95% (OOO) and the Netherlands at 100% (OOO), while Greece had an 80% (FTB) limit. | contradicted | high | number | Greece: the ESRB entry says 90% for first-time buyers and 80% for later buyers. The table on the page has the same mistake, so the text repeats an error in its input. |
| `capital_overall_analysis.6` | Countries like AT and FI have a total of 6% without a CCyB. | contradicted | high | number | Finland has 6%, but Austria has 7.25%. |
| `profile_germany.1` | Germany has implemented several macroprudential buffers and borrower-based measures. | contradicted | high | status | The ESRB data has no borrower-based measure for Germany, and the profile names none. |
| `bbm_decisions_analysis.4` | Malta's Debt Service Coverage Ratio (DSCR) for Buy-to-Let real estate lending was applicable on March 26, 2026. | contradicted | medium | wording | The date is right, the scope is not. The rule covers all lending to legal persons for residential property; buy-to-let is only one part. Decide whether this is an error or a short form. |
| `ltv_analysis.4` | No data was provided for green loans. | contradicted | medium | status | The ESRB lists a 90% LTV limit for green loans in Hungary. The table given to the model did not have it. The sentence also speaks about the input, not about policy. |
| `institution_denmark.5` | Subsequently, the Minister for Industry, Business and Financial Affairs has the authority to implement these recommended buffers or to publicly explain the rationale if a recommendation is not followed. | not verifiable | low | added fact | The word "publicly" is not in the data. The rest agrees. |

### Agreement between the AI proposals and the owner

Not known yet. It needs the final labels of the owner.

## 7. Other findings

These points go beyond the sampled claims. They are not counted in the figures above, were found by the
AI model, and still need the owner's confirmation.

1. **Start dates.** The table given to the model has a column "in force since". It holds the date of the latest ESRB
   entry, also when that entry only renews a buffer. The model then writes that the rate applies "since" that day.
   The mistake is in the input, so every renewed buffer is at risk.
2. **A wrong ranking.** The comment on SyRB rates says that Bulgaria has the highest general buffer, 3%. The same
   sentence gives 4.5% for Norway. This was noticed when reading the texts, before the sample was drawn.
3. **LTV table.** Several rows differ from the ESRB entries. Greece shows 80% for first-time buyers (ESRB: 90%),
   Lithuania 85% (90% since August 2026) and Iceland 90% (85% since June 2022). The Czech 70% limit is shown for
   owner-occupiers but applies to investment and third homes. Austria is shown as binding, but its limit has been
   non-binding since July 2025. A check of the text against this table cannot find such errors.
4. **United Kingdom.** The profile says that the Bank of England decides on policy. The institutional data has no
   entry for the country, so the model added this from elsewhere.
5. **Double entry.** The page data holds the Czech Republic twice, also as "Czechia". Its text was counted once.

## 8. Automatic checks

Each check was run again on the 90 claims, without calling a model, and compared with the labels used in section 6:

| Check | Claims covered | Contradicted claims caught | Other claims flagged by mistake |
| --- | --- | --- | --- |
| Denied systemic risk buffer | 25 | 0 of 6 | 0 of 84 |
| Quote is in the source | 0 | 0 of 6 | 0 of 84 |

Read this table with care:

- **Denied systemic risk buffer.** It covers country profiles only. The build replaces a text that this check flags, so
  the published texts have already passed it. The table shows what is left over, not how well the check works.
- **Quote is in the source.** It tests quotes behind extracted LTV, DTI and LTI values. The texts in this report have
  no such quotes, so it cannot protect them.
- **Numbers match the input.** This check is still being built and was not measured. It will be added when it is
  merged. It can find a wrong total, but not a wrong value that was already in the input, and not a wrong statement
  without a number.

With so few contradicted claims in the sample, any catch rate is a rough indication only.

## 9. Limits

- **Small sample.** Ninety claims cannot prove that errors are rare. Even with no error in 25 claims, the true share
  in that text type could be up to 13%. Rare but serious errors can be missed.
- **One version.** The model writes new texts at each full build. The results do not cover other versions.
- **Data taken as given.** A claim that repeats an error in the processed tables counts as supported, unless the ESRB
  description next to it shows the error. The institutional data is the project's own file and was not checked against laws.
- **Omissions are not measured.** A text can leave out something important and still have no wrong claim.
- **Whole sentences.** Long sentences hold more facts and are more often wrong. The shares are not error rates by fact.
- **Linked claims.** Summaries repeat comments, and sentences of one text share their input. The true intervals are
  somewhat wider than shown.
- **One labeller, not independent.** The owner of the project gives the final labels and sees the AI proposals, which
  can pull the decision towards them. A second expert without the proposals would be stronger evidence.
- **AI in the validation.** An AI model wrote the protocol, the proposals, the code and this draft. It had read the
  texts before it wrote the protocol. The acceptance limits are the project's own choice.

## 10. Monitoring

Proposed, not yet in place:

1. Label a new sample of about 30 claims after each change of model, prompt or input table, and once a year.
2. Track the contradicted share and the number of errors with high severity against this report.
3. Keep every confirmed error as a test case for the automatic checks.
4. Stop publishing a text type if its contradicted share is clearly above the limit in the protocol.

## 11. Reproducing the results

`python validation/results.py` builds this report from the labelling sheet and the snapshot. It checks the hashes and
the drawn claims, and it stops while a final label is missing.
