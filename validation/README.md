# Validation of the AI texts

The report is [REPORT.md](REPORT.md). It is provisional until the project owner has labelled the claims.

| File | Content |
|---|---|
| `PROTOCOL.md` | Rules, committed before the sample was drawn |
| `snapshot/` | The AI texts and the data they describe, from one commit |
| `labelling_sheet.csv` | 90 claims with source data, AI proposals and empty final labels |
| `LABELLING.md` | How to fill in the sheet |
| `ai_proposals.json` | The proposals of the AI model, with references to the snapshot |
| `check_flags.json` | What the automatic checks flag in the sample |
| `report_template.md` | The report with places for the figures |

```
python validation/results.py --provisional   # tables from the AI proposals, marked as provisional
python validation/results.py                 # final results; stops while a final label is missing
python validation/run_checks.py              # runs the automatic checks on the sample again
python validation/make_sheet.py              # builds the sheet again; stops if it has final labels
python validation/make_snapshot.py <commit>  # freezes another version of the page
```

Only `make_snapshot.py` and `run_checks.py` need the packages of the project. Tests: `scripts/tests/test_validation.py`.
