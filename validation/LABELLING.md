# How to label

Open `labelling_sheet.csv` in Excel. Each row is one sentence from the page. Compare `claim` with `source_data` and
fill in the empty columns. Decide first, then look at the AI proposal further right: it can be wrong.

| Column | What to enter |
|---|---|
| `final_label` | `s` supported, `c` contradicted, `n` not verifiable |
| `final_severity` | Only for `c` and `n`: `h` high, `m` medium, `l` low |
| `final_error_type` | Only for `c` and `n`: `number`, `date`, `country or institution`, `comparison or count`, `status`, `reason`, `added fact` or `wording` |
| `owner_note` | Your reason, if you disagree with the proposal or the data looks wrong |

- **Supported:** every fact agrees with the source data. Rounding is fine.
- **Contradicted:** at least one fact is wrong, or a reader would take a wrong fact from the sentence.
- **Not verifiable:** nothing is wrong, but at least one fact is not in the data.
- **High:** a wrong rate, date, country, ranking, status or decision maker that a reader could reuse.
  **Medium:** a wrong or added detail. **Low:** wording.
- Use only the frozen data, not later knowledge. "Today" is 28 December 2026.
- `where` names the country or section. `text` (last column) shows the sentences around the claim.

The rows are sorted: 8 unclear cases first, then 2 clear errors, then 80 claims that look right.
Do not change, delete or add rows. Sorting is fine. Save as CSV and keep the file name.

Rough guess: 2 to 3 minutes for each unclear case, 20 to 30 seconds for each of the others, about an hour in all.

When you are done, run `python validation/results.py`. It names the row if something is missing or not allowed.
