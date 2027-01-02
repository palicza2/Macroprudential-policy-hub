"""
DataFrame utilities.
Data cleaning and manipulation functions.
"""

import re
import calendar
from datetime import datetime

import pandas as pd


def get_latest_quarter_end():
    """Return end date of the current quarter (assumed no rate change until then)."""
    now = datetime.now()
    q = (now.month - 1) // 3 + 1
    end_month = 3 * q
    last_day = calendar.monthrange(now.year, end_month)[1]
    return pd.Timestamp(datetime(now.year, end_month, last_day))


_IN_FORCE = r"applicable|active"
_NOT_IN_FORCE = r"not active|inactive|not applicable|no longer|revoked|deactivated|expired"


def is_in_force(status: pd.Series) -> pd.Series:
    """
    True where an ESRB status text means the measure applies today.

    "Not active" contains the word "active", so the negative terms must win.
    """
    text = status.astype("object").map(lambda v: "" if pd.isna(v) else str(v).lower())
    return text.str.contains(_IN_FORCE, regex=True) & ~text.str.contains(_NOT_IN_FORCE, regex=True)


def clean_columns(df):
    """Clean DataFrame column names."""
    df.columns = df.columns.astype(str).str.strip().str.replace('\n', ' ').str.replace('  ', ' ')
    return df


def find_header_row(df, keyword="Country"):
    """Find the header row in a DataFrame."""
    for i in range(min(20, len(df))):
        if any(keyword.lower() in str(val).lower() for val in df.iloc[i].values):
            return i
    return 0


def extract_rate(text):
    """
    Extract rate value from text.
    
    Args:
        text: Text to extract rate from
        
    Returns:
        Extracted rate as float, or 0.0 if not found
    """
    if pd.isna(text):
        return 0.0
    text_str = str(text).lower().replace(',', '.')
    matches = re.findall(r'(\d+(?:\.\d+)?)', text_str)
    valid_rates = []
    for m in matches:
        val = float(m)
        # Skip years (1990-2030) and values > 50 (likely not rates)
        if (val.is_integer() and 1990 <= val <= 2030) or val > 50:
            continue
        valid_rates.append(val)
    return max(valid_rates) if valid_rates else 0.0


def ccyb_schedule(ccyb_df: pd.DataFrame) -> pd.DataFrame:
    """
    Every CCyB rate that took effect, or will, one row per country and start date.

    `date` is the day a rate starts to apply, often a year after `decision_date`.
    Decisions are read in the order they were taken, because a later one cancels
    whatever had not started yet: most increases announced in 2019 never applied.
    Confirmations repeat a rate already listed, so they add nothing. The database can hold
    only the confirmation of a rate; then it stands in for the original decision.
    """
    if ccyb_df is None or ccyb_df.empty or not {"date", "rate"} <= set(ccyb_df.columns):
        return pd.DataFrame()
    df = ccyb_df.copy()
    df["date"] = pd.to_datetime(df["date"], errors="coerce")
    df["rate"] = pd.to_numeric(df["rate"], errors="coerce")
    df = df.dropna(subset=["date", "rate"])
    df["_decided"] = pd.to_datetime(df["decision_date"], errors="coerce") if "decision_date" in df.columns else df["date"]
    df["_decided"] = df["_decided"].fillna(df["date"])
    if "status" in df.columns:
        df["_confirms"] = df["status"].astype(str).str.contains("confirm", case=False)
    else:
        df["_confirms"] = False
    key = "country" if "country" in df.columns else "iso2"
    kept = []
    for _, group in df.sort_values(["_decided", "date"], kind="stable").groupby(key):
        rows: list = []
        for row in group.to_dict("records"):
            applies = [r for r in rows if r["date"] <= row["date"]]
            if row["_confirms"] and applies and applies[-1]["rate"] == row["rate"]:
                continue
            later = [r for r in rows if r["date"] > row["date"]] if row["_confirms"] else []
            rows = [r for r in applies if r["date"] < row["date"]] + [row] + later
        kept.extend(rows)
    return pd.DataFrame(kept).drop(columns=["_decided", "_confirms"]).reset_index(drop=True)


def ccyb_in_force(ccyb_df: pd.DataFrame, today=None) -> pd.DataFrame:
    """
    The CCyB rate that applies today, one row per country.

    `credit_gap` and its date come from the newest decision, which is usually a later confirmation.
    """
    today = pd.Timestamp(today) if today is not None else pd.Timestamp.now().normalize()
    schedule = ccyb_schedule(ccyb_df)
    if schedule.empty:
        return pd.DataFrame()
    key = "country" if "country" in schedule.columns else "iso2"
    now = schedule[schedule["date"] <= today].groupby(key).tail(1).reset_index(drop=True)
    if {"credit_gap", "decision_date"} <= set(ccyb_df.columns):
        newest = ccyb_df.assign(_decided=pd.to_datetime(ccyb_df["decision_date"], errors="coerce"))
        newest = newest.sort_values(["_decided", "date"], kind="stable").groupby(key).tail(1)
        newest = newest.set_index(key)
        for column in ("credit_gap", "credit_gap_date"):
            if column in newest.columns:
                now[column] = now[key].map(newest[column])
    return now


def ccyb_announced(ccyb_df: pd.DataFrame, today=None) -> pd.DataFrame:
    """CCyB rates that are decided but do not apply yet."""
    today = pd.Timestamp(today) if today is not None else pd.Timestamp.now().normalize()
    schedule = ccyb_schedule(ccyb_df)
    return schedule[schedule["date"] > today].reset_index(drop=True) if not schedule.empty else schedule


def ccyb_change_only_points(ccyb_df: pd.DataFrame) -> pd.DataFrame:
    """
    The dates on which each country's CCyB rate changed, by the day it took effect.
    Between these points the rate stays the same (step behaviour).
    """
    schedule = ccyb_schedule(ccyb_df)
    if schedule.empty:
        return pd.DataFrame()
    key = "country" if "country" in schedule.columns else "iso2"
    changed = schedule["rate"] != schedule.groupby(key)["rate"].shift()
    cols = [c for c in ["country", "date", "rate", "credit_gap", "iso2", "iso3"] if c in schedule.columns]
    return schedule.loc[changed, cols].reset_index(drop=True)
