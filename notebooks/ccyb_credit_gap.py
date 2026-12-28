"""Calculations for ccyb_credit_gap.ipynb: CCyB rates against the credit gap and the buffer guide."""
import sys
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from utils.dataframe import ccyb_schedule  # noqa: E402

SOURCE = ROOT / "data" / "esrb.ccybd_CCyB_data.xlsx"

COLUMNS = {
    "Country": "country",
    "Decision on": "decision",
    "Date of Announcement": "announced",
    "CCyB rate": "rate",
    "Type of setting": "setting",
    "Application since": "applies",
    "Credit-to-GDP": "ratio",
    "Reference date": "reference",
    "Credit Gap": "gap",
    "Buffer Guide": "guide",
    "Additional Gap": "extra_gap",
    "Additional benchmark": "extra_guide",
    "Justification": "text",
}

LOWER, UPPER, MAX_GUIDE = 2.0, 10.0, 2.5  # Basel Committee (2010); Recommendation ESRB/2014/1
TOLERANCE = 0.25  # guides are usually rounded to a multiple of 0.25


def load_decisions(path=SOURCE) -> pd.DataFrame:
    """All decisions with short column names, in order of announcement. `excel_row` is the row in the file."""
    df = pd.read_excel(path)
    df["excel_row"] = df.index + 2
    df = df.rename(columns=COLUMNS)[[*COLUMNS.values(), "excel_row"]]
    order = ["country", "announced", "decision", "applies"]
    return df.sort_values(order, kind="stable").reset_index(drop=True)


def rule_guide(gap):
    """Buffer guide in %: 0 up to a gap of 2 points, then a straight line to 2.5 at 10 points."""
    return ((gap - LOWER) * MAX_GUIDE / (UPPER - LOWER)).clip(0, MAX_GUIDE)


def deviating_guides(df: pd.DataFrame, tolerance: float = TOLERANCE) -> pd.DataFrame:
    """Decisions whose guide is more than `tolerance` away from the rule."""
    out = df.assign(rule=rule_guide(df["gap"]))
    out["difference"] = out["guide"] - out["rule"]
    return out[out["difference"].abs() > tolerance + 1e-9].reset_index(drop=True)


def evidence(df: pd.DataFrame, tolerance: float = TOLERANCE) -> pd.DataFrame:
    """
    What the file itself says about each deviating guide.

    `sign_error`: the gap fits the decisions before and after it (within 5 points) only with the
    opposite sign, and the guide then follows the rule.
    `misplaced`: the gap fits the neighbours' additional (national) gap, not their standard gap.
    `guide_only`: the gap fits its neighbours, so the guide is the odd value.
    """
    rows = []
    for dev in deviating_guides(df, tolerance).to_dict("records"):
        country = df[df["country"] == dev["country"]]
        at = country["excel_row"].tolist().index(dev["excel_row"])
        near = pd.concat([country.iloc[max(at - 1, 0):at], country.iloc[at + 1:at + 2]])
        gaps, extra = near["gap"].dropna(), near["extra_gap"].dropna()
        gap = dev["gap"]

        def fits(value, others):
            return len(others) > 0 and (others - value).abs().max() <= 5

        flipped = rule_guide(pd.Series([-gap])).iloc[0]
        dev["gap_before"] = country["gap"].iloc[at - 1] if at else float("nan")
        dev["gap_after"] = country["gap"].iloc[at + 1] if at + 1 < len(country) else float("nan")
        dev["guide_only"] = fits(gap, gaps)
        dev["misplaced"] = not dev["guide_only"] and fits(gap, extra)
        dev["sign_error"] = (not dev["guide_only"] and not dev["misplaced"]
                             and fits(-gap, gaps) and abs(flipped - dev["guide"]) <= tolerance)
        rows.append(dev)
    return pd.DataFrame(rows)


def latest_decisions(df: pd.DataFrame, date=None) -> pd.DataFrame:
    """The last decision each country had announced by `date` (default: the end of the file)."""
    known = df if date is None else df[df["announced"] <= pd.Timestamp(date)]
    return known.groupby("country").tail(1).reset_index(drop=True)


def rates_in_force(df: pd.DataFrame, date) -> pd.Series:
    """The rate that applied in each country on `date`, using only decisions announced by then."""
    known = df[df["announced"] <= pd.Timestamp(date)]
    schedule = ccyb_schedule(known.rename(columns={"applies": "date", "decision": "decision_date", "setting": "status"}))
    if schedule.empty:
        return pd.Series(dtype=float)
    return schedule[schedule["date"] <= pd.Timestamp(date)].groupby("country")["rate"].last()


def quarterly_panel(df: pd.DataFrame, end) -> pd.DataFrame:
    """One row per country and quarter-end: rate announced, rate in force, guide and age of the guide's data."""
    parts = []
    for date in pd.date_range("2015-12-31", end, freq="QE"):
        last = latest_decisions(df, date)[["country", "rate", "guide", "reference"]]
        last = last.rename(columns={"rate": "announced_rate"})
        last["in_force"] = last["country"].map(rates_in_force(df, date))
        last["guide_age_years"] = (date - last["reference"]).dt.days / 365.25
        parts.append(last.assign(date=date))
    return pd.concat(parts, ignore_index=True)


# Countries with a positive neutral CCyB framework and their target rate in %. For Cyprus and
# Iceland it is a minimum; Denmark and Norway build up early without a target.
# Source: ECB/ESRB joint report, January 2025, p. 10 and section 3.1 (p. 25). The report's text gives
# no figure for Ireland; its 1.5 comes from the justification of the Irish decision of June 2023.
NEUTRAL_TARGET = {
    "Cyprus": 0.5, "Czech Republic": 1.0, "Denmark": None, "Estonia": 1.0, "Spain": 1.0, "Greece": 0.5,
    "Hungary": 1.0, "Ireland": 1.5, "Iceland": 2.0, "Lithuania": 1.0, "Latvia": 1.0, "Netherlands": 2.0,
    "Norway": None, "Poland": 2.0, "Portugal": 0.75, "Sweden": 2.0, "Slovenia": 1.0,
}

SOURCE_ERROR, NATIONAL_CHOICE = "source error", "national choice"

# Our reading of each deviating guide, by country and decision date: cause, what is wrong, why.
# Text in {braces} is filled from the row, so no figure is typed here.
VERDICTS = {
    ("Belgium", "2016-09-28"): (
        NATIONAL_CHOICE, "guide follows the national gap",
        "The guide fits the national gap ({extra_gap}), not the standard one. The NBB's June 2017 notification "
        "says it decides on the narrow bank-loan gap because the standard gap is volatile. That the guide was "
        "filled in on the same basis is our inference."),
    ("Belgium", "2016-12-21"): (
        NATIONAL_CHOICE, "guide follows the national gap",
        "Same as the decision before: the guide fits the national gap ({extra_gap})."),
    ("Denmark", "2018-06-25"): (
        SOURCE_ERROR, "guide",
        "The gap is in line with the decisions before ({gap_before}) and after ({gap_after}), both with a guide "
        "of 0. Where the reported guide comes from is unclear."),
    ("Malta", "2017-10-02"): (
        SOURCE_ERROR, "sign of the gap",
        "Gaps before and after are {gap_before} and {gap_after}, and the justification says the gap is negative."),
    ("Netherlands", "2019-05-20"): (
        SOURCE_ERROR, "sign of the gap",
        "Gaps before and after are {gap_before} and {gap_after}, and the justification calls the gap deeply negative."),
    ("Norway", "2015-12-17"): (
        SOURCE_ERROR, "national gap in the standard column",
        "The next decision has a national gap of {next_extra_gap} and a standard gap of {gap_after}. Here the "
        "national gap field is empty, but its guide ({extra_guide}) fits the reported gap. The row before has no gap, "
        "so this rests on one neighbour."),
    ("Norway", "2018-03-15"): (
        SOURCE_ERROR, "standard and national gap swapped",
        "The neighbours have standard gaps of {gap_before} and {gap_after} and positive national gaps. Exchanging "
        "the two values ({gap} and {extra_gap}) makes both columns fit."),
    ("Poland", "2025-09-25"): (
        SOURCE_ERROR, "sign of the gap",
        "The decision before has a gap of {gap_before} and the credit-to-GDP ratio has fallen since. The "
        "justification gives no figure, and there is no later decision to compare with."),
    ("Spain", "2018-03-20"): (
        SOURCE_ERROR, "sign of the gap",
        "The justification itself gives the gap as negative, with the same value; neighbours are {gap_before} "
        "and {gap_after}."),
}


def explained(df: pd.DataFrame) -> pd.DataFrame:
    """The deviating guides with cause, faulty field and reason. A row without a verdict is `unclear`."""
    out = evidence(df)
    country = df.groupby("country")
    out["next_extra_gap"] = out["excel_row"].map(
        dict(zip(df["excel_row"], country["extra_gap"].shift(-1))))
    causes = []
    for row in out.to_dict("records"):
        cause, field, why = VERDICTS.get((row["country"], f"{row['decision']:%Y-%m-%d}"), ("unclear", "", ""))
        values = {k: f"{v:.2f}" for k, v in row.items() if isinstance(v, float)}
        causes.append((cause, field, why.format(**values)))
    out[["cause", "field", "why"]] = causes
    return out


def corrected(df: pd.DataFrame) -> pd.DataFrame:
    """The decisions with the source errors in `VERDICTS` put right. National choices stay as reported."""
    out = df.copy()
    for row in explained(df).to_dict("records"):
        at = out["excel_row"] == row["excel_row"]
        if row["field"] == "sign of the gap":
            out.loc[at, "gap"] = -row["gap"]
        elif row["field"] == "guide":
            out.loc[at, "guide"] = row["rule"]
        elif row["field"] == "standard and national gap swapped":
            out.loc[at, ["gap", "extra_gap"]] = [row["extra_gap"], row["gap"]]
        elif row["field"] == "national gap in the standard column":
            out.loc[at, ["gap", "extra_gap"]] = [float("nan"), row["gap"]]
    return out


def other_oddities(df: pd.DataFrame) -> dict:
    """Rows with other likely entry errors. They do not change the results, but could be reported too."""
    lag = (df["announced"] - df["decision"]).dt.days.abs()
    key = [c for c in df.columns if c not in ("excel_row", "text")]
    return {
        "National guide above 2.5% (entered in basis points?)": df[df["extra_guide"] > MAX_GUIDE],
        "Decision and announcement more than 180 days apart": df[lag > 180],
        "Reference date after the announcement": df[df["reference"] > df["announced"]],
        "Same decision listed twice": df[df.duplicated(key)],
    }
