# Validation report: AI texts of the Macroprudential Hub

{{status}}

| | |
|---|---|
| Object | AI texts on https://map-hub.paliczek.hu, written by `{{text_model}}` |
| Version tested | Commit `{{commit}}`, published {{published}} |
| Method | 90 claims, stratified random sample, compared with the frozen ESRB data |
| Report drafted by | Claude Opus 5.6, an AI model |
| Final labels by | The project owner, a macroprudential expert |

## 1. Summary

{{summary}}

Judgement under the limits fixed in the protocol: {{judgement}}.

{{weakest}} Section 7 lists further findings; some errors start in the tables given to the model, not in its writing.

## 2. Purpose and scope

The page publishes texts that no person reads before they go online. This report measures how many of their factual
claims agree with the data. It tests the texts, not the ESRB data and not the way the pipeline reads the ESRB files.

In scope are the texts a visitor can read: overview summaries (4), comments on charts and tables (15), country
profiles (31) and institutional descriptions (30). Out of scope are the news summary, AI keywords in tables, and
values that a model helped to extract into the LTV and DTI tables.

The texts will change after this snapshot. A check that compares numbers in the texts with their input, and a better
text on CCyB decisions, are being built in parallel. The results describe commit `{{commit}}` only.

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
  the weights, the 90 claims carry as much information as about {{effective_n}} drawn evenly.

## 6. Results

Share of claims, with 95% intervals:

{{shares}}

Contradicted claims with high severity, all types weighted: {{high}}.

### Errors by type and severity

{{types}}

### Errors found in the sample

{{errors}}

### Agreement between the AI proposals and the owner

{{agreement}}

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

{{checks}}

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
