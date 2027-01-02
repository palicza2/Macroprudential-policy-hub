"""
What an ESRB list entry means today.

The ESRB publishes its list of measures a few times a year, and a status is only true on the
day the file was written. "Not active" on an entry that starts later means "not started yet",
not "ended". The ESRB's overview of capital requirements is newer and lists the rates that
banks must meet, so it has the last word on systemic risk buffer (SyRB) levels.
"""
from __future__ import annotations

import logging
import re
from typing import Dict, Optional, Tuple

import country_converter as coco
import pandas as pd

from utils.dataframe import is_in_force

logger = logging.getLogger(__name__)

APPLIES = "Is currently applicable"
NOT_STARTED = "Not active yet"
# CRD V: from this day the SyRB is added to the O-SII buffer. Before, the higher of the two applied.
CRD_V = pd.Timestamp("2020-12-29")

NUM = r"(\d+(?:\.\d+)?)"
PCT = r"\s*(?:%|per\s?cent\b)"


def workbook_date(xl: pd.ExcelFile) -> Optional[pd.Timestamp]:
    """The "Last update" date on the contents page of the ESRB list of measures."""
    for row in xl.parse(0, header=None).itertuples(index=False):
        cells = [c for c in row if pd.notna(c)]
        for label, value in zip(cells, cells[1:]):
            if "last update" in str(label).lower():
                date = pd.to_datetime(value, errors="coerce")
                return None if pd.isna(date) else date
    return None


def as_of_date(cells) -> Optional[pd.Timestamp]:
    """The date in a title such as "Combined buffer requirements as of 30 June 2026"."""
    for cell in cells:
        found = re.search(r"as of\s+(\d{1,2}\s+\w+\s+\d{4})", str(cell), re.I)
        if found:
            date = pd.to_datetime(found.group(1), errors="coerce")
            return None if pd.isna(date) else date
    return None


def settle_status(df: pd.DataFrame, as_of: Optional[pd.Timestamp], today=None) -> pd.DataFrame:
    """Rewrite "Not active" on entries that had not started when the file was written."""
    today = pd.Timestamp(today) if today is not None else pd.Timestamp.now().normalize()
    df = df.copy()
    if as_of is None:
        logger.warning("No 'Last update' date in the ESRB file: statuses are used as they are")
        return df
    waiting = (
        df["status"].astype(str).str.strip().str.lower().eq("not active")
        & (df["date"] >= as_of)
        & df["revocation_date"].isna()
    )
    df.loc[waiting & (df["date"] <= today), "status"] = APPLIES
    df.loc[waiting & (df["date"] > today), "status"] = NOT_STARTED
    return df


def has_started(df: pd.DataFrame, today=None) -> bool:
    """True if an entry stored as "not active yet" has started since."""
    if df is None or df.empty or "status" not in df.columns:
        return False
    today = pd.Timestamp(today) if today is not None else pd.Timestamp.now().normalize()
    return bool(((df["status"] == NOT_STARTED) & (pd.to_datetime(df["date"]) <= today)).any())


def _covers(newer: str, older: str) -> bool:
    return newer == older or (newer == "Real Estate (CRE & RRE)" and "Real Estate" in older)


def retire_replaced(df: pd.DataFrame) -> pd.DataFrame:
    """A newer SyRB entry in force replaces older ones for the same exposures, also at 0%."""
    df = df.copy()
    df["replaced_rate"] = float("nan")
    df["wider_scope"] = False
    for _, group in df[is_in_force(df["status"])].groupby("iso2"):
        for i, newer in group.iterrows():
            older = group[(group["date"] < newer["date"])
                          & group["exposure_type"].map(lambda e, n=newer["exposure_type"]: _covers(n, e))]
            if older.empty:
                continue
            df.loc[older.index, "status"] = "Not active (replaced)"
            last = older.sort_values("date").iloc[-1]
            df.loc[i, "replaced_rate"] = last["rate_numeric"]
            df.loc[i, "wider_scope"] = last["exposure_type"] != newer["exposure_type"]
    return df


def parse_rate(text) -> float:
    """
    SyRB rate in an ESRB description, in percent. A range gives its top, because
    buffer levels on the site are the highest that apply to any bank.
    """
    if pd.isna(text):
        return 0.0
    text = str(text).replace(",", ".")

    def valid(values):
        return [float(v) for v in values if 0 <= float(v) <= 20.0]

    steps = valid(re.findall(NUM + PCT + r"\s+as\s+(?:of|from)\s+\d", text, re.I))
    if len(steps) > 1:
        return steps[-1]
    named = valid(re.findall(r"(?:SyRB|SRB|buffer)\)?\s+of\s*" + NUM + PCT, text, re.I))
    if named:
        return max(named)
    span = re.search(NUM + PCT + r"?\s*(?:-|–|to|and)\s*" + NUM + PCT, text, re.I)
    before = text[:span.start()].lower().split()[-1:] if span else []
    if span and before and before[0] != "from" and valid(span.groups()):
        return max(valid(span.groups()))
    if span and before == ["from"] and valid([span.group(2)]):
        return float(span.group(2))
    listed = re.search(rf"{NUM}{PCT}(?:\.?\s+{NUM}{PCT})*\s+or\s+{NUM}{PCT}", text, re.I)
    if listed:
        return max(valid(re.findall(NUM + PCT, listed.group(0), re.I)) or [0.0])
    top = re.search(r"up to a \w+ of\s*" + NUM + PCT, text, re.I)
    if top and valid(top.groups()):
        return float(top.group(1))
    for pattern in (
        r"(?:SRB|SyRB|systemic\s+risk\s+buffer|buffer)\s+(?:of|is|at|:)\s*" + NUM + PCT,
        r"rate\s*(?:of|is|at|:)\s*" + NUM + PCT,
        NUM + PCT + r"\s*(?:SRB|s?SyRB|systemic\s+risk\s+buffer|buffer)",
    ):
        rates = valid(re.findall(pattern, text, re.I))
        if rates:
            return max(rates)
    # The smallest of several loose figures: the others are often GDP or lending shares
    rates = valid(re.findall(NUM + PCT, text, re.I))
    return min(rates) if rates else 0.0


def overview_syrb(raw: pd.DataFrame) -> Tuple[Optional[pd.Timestamp], Dict[Tuple[str, str], Tuple[float, float]]]:
    """Date of the ESRB overview, and {(iso2, General or Sectoral): (lowest, highest rate)}."""
    found = re.search(r"as of (\d{1,2} \w+ \d{4})", str(raw.iloc[0, 0]))
    header = [str(v).lower() for v in raw.iloc[4]]
    columns = [i for i, name in enumerate(header) if "syrb" in name]
    if not found or not columns:
        return None, {}
    first = columns[0]
    levels: Dict[Tuple[str, str], Tuple[float, float]] = {}
    countries = set()
    for _, row in raw.iloc[5:].iterrows():
        # Only country rows have a name in the first column and a conservation buffer
        if not isinstance(row.iloc[0], str) or pd.isna(pd.to_numeric(row.iloc[3], errors="coerce")):
            continue
        iso2 = coco.convert(names=[row.iloc[0].strip()], to="iso2", not_found=None)
        if not iso2 or len(str(iso2)) != 2:
            continue
        countries.add(iso2)
        for column, kind in ((first, "General"), (first + 1, "Sectoral")):
            rates = [float(r) for r in re.findall(NUM + r"\s*%", str(row.iloc[column]))]
            if rates:
                kind = "Sectoral" if "(s)" in str(row.iloc[column]) else kind
                levels[(iso2, kind)] = (min(rates), max(rates))
    levels = {key: value for key, value in levels.items() if value[1] > 0}
    if len(countries) < 20:
        logger.warning("ESRB overview: only %s countries read, not used for SyRB levels", len(countries))
        return None, {}
    return pd.to_datetime(found.group(1)), levels


def apply_overview(df: pd.DataFrame, date: Optional[pd.Timestamp], levels: dict, today=None) -> pd.DataFrame:
    """Bring the SyRB entries in force into line with the ESRB overview."""
    df = df.copy()
    df["rate_min"] = df["rate_numeric"]
    df["rate_seen"] = pd.Series(pd.NaT, index=df.index, dtype="datetime64[ns]")  # set if the start of the rate is not published
    if date is None:
        return df
    label = f"{date.day} {date:%B %Y}"
    # Entries that started after the overview was written are newer than it
    active = is_in_force(df["status"]) & (df["date"] <= date)
    listed = df[active & (df["rate_numeric"] > 0)].groupby("iso2")["syrb_type"].agg(set).to_dict()
    levels = dict(levels)
    for iso2 in {country for country, _ in levels}:
        # The overview puts Hungary's sectoral buffer in the general column. One buffer in each
        # source, under different headings, is the same buffer: the list of measures describes it.
        ours = listed.get(iso2, set()) - {"Regional"}
        theirs = {kind for country, kind in levels if country == iso2}
        if len(ours) == 1 and len(theirs) == 1 and ours != theirs:
            levels[(iso2, ours.pop())] = levels.pop((iso2, theirs.pop()))
    for (iso2, kind), rows in df[active].groupby(["iso2", "syrb_type"]):
        if kind == "Regional":
            continue  # the overview lists national levels only
        if (iso2, kind) not in levels:
            gone = rows[rows["rate_numeric"] > 0].index
            for i in gone:
                old_rule = "higher" in str(df.at[i, "Interaction with O-SII"]).lower() and df.at[i, "date"] < CRD_V
                df.at[i, "revocation_date"] = CRD_V if old_rule else date
                df.at[i, "status"] = f"Not active (not in ESRB overview {date:%Y-%m-%d})"
            if len(gone):
                logger.info("SyRB %s %s: not in the overview of %s, no longer in force", iso2, kind, label)
            continue
        low, high = levels[(iso2, kind)]
        newest = rows["date"].idxmax()
        corrected = rows["rate_numeric"].max() != high
        if corrected:
            logger.info("SyRB %s %s: %s%% in the list, %s%% in the overview of %s", iso2, kind,
                        df.at[newest, "rate_numeric"], high, label)
            if df.at[newest, "rate_numeric"] > 0:
                df.at[newest, "rate_seen"] = date
            df.at[newest, "rate_numeric"] = high
            df.at[newest, "description"] = f"{df.at[newest, 'description']} ESRB overview of {label}: up to {high:g}%."
        if corrected or low < high:
            df.at[newest, "rate_min"] = low
    known = set(zip(df.loc[is_in_force(df["status"]), "iso2"], df.loc[is_in_force(df["status"]), "syrb_type"]))
    for key in sorted(set(levels) - known):
        logger.warning("SyRB %s %s: in the ESRB overview but no entry in force in the list of measures", *key)
    return df


def rate_label(low: float, high: float) -> str:
    if high <= 0:
        return "0% / Inactive"
    return f"{high:g}%" if low == high else f"{low:g}–{high:g}%"
