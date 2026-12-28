# Notebooks

`ccyb_credit_gap.ipynb` compares the CCyB rates set in the EEA with the credit gap and the buffer guide, and checks the reported guide against the Basel/ESRB rule. It is saved with its outputs, so it can be read on GitHub without running it.

The calculations are in `ccyb_credit_gap.py`. The notebook only draws the charts and writes the text around the figures.

## Run it

Tested with Python 3.13. The run itself needs no network. From the repository root:

```bash
pip install pandas==3.1.2 openpyxl==3.1.5 requests==2.34.2 matplotlib==3.11.2 jinja2==3.1.6 nbconvert ipykernel
jupyter nbconvert --to notebook --execute --inplace notebooks/ccyb_credit_gap.ipynb
```

This takes about half a minute. `matplotlib`, `nbconvert` and `ipykernel` are not in `requirements.txt`, because the pipeline does not use them. `requests` is needed only because the shared `utils` package imports it.

The pipeline refreshes the source file in `data/`. After an update, run the notebook again: every figure is recalculated. A new deviating guide is marked "unclear" until someone adds a verdict to `VERDICTS` in the module.

## Tests

```bash
python -m unittest scripts.tests.test_ccyb_credit_gap
```
