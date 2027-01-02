from __future__ import annotations

import logging
from typing import Optional

import pandas as pd

from utils.dataframe import ccyb_announced, ccyb_change_only_points, ccyb_in_force

logger = logging.getLogger(__name__)


def ccyb_level_groups(ccyb_df: Optional[pd.DataFrame], today=None) -> str:
    """Countries listed under their CCyB rate, highest first, so the model does not have to group them."""
    df = ccyb_in_force(ccyb_df, today)
    if df.empty:
        return ""
    return "\n".join(
        f"{rate:g}% in force ({len(group)} countries): {', '.join(sorted(group['country']))}"
        for rate, group in sorted(df.groupby("rate"), key=lambda item: -item[0])
    )


def ccyb_gap_groups(ccyb_df: Optional[pd.DataFrame], today=None) -> str:
    """Countries split by the sign of their credit-to-GDP gap, each with its CCyB rate in force."""
    df = ccyb_in_force(ccyb_df, today)
    if df.empty or "credit_gap" not in df.columns:
        return ""
    missing = sorted(df.loc[df["credit_gap"].isna(), "country"])
    df = df.dropna(subset=["credit_gap"]).sort_values("credit_gap", ascending=False)
    groups = (
        ("Positive gap", df[df["credit_gap"] > 0]),
        ("Gap of zero", df[df["credit_gap"] == 0]),
        ("Negative gap", df[df["credit_gap"] < 0]),
    )
    return "\n".join(
        f"{name} ({len(group)} countries): "
        + ("; ".join(f"{r.country} gap {r.credit_gap:.1f}, CCyB {r.rate:g}%" for r in group.itertuples()) or "none")
        for name, group in groups
    ) + (f"\nGap not reported: {', '.join(missing)}" if missing else "") + "\nThree lowest gaps: " + "; ".join(
        f"{r.country} {r.credit_gap:.1f}" for r in df.sort_values("credit_gap").head(3).itertuples()
    ) + (f"\n{note}" if (note := ccyb_gap_note(ccyb_df, today)) else "")


def ccyb_gap_note(ccyb_df: Optional[pd.DataFrame], today=None) -> str:
    """How old the credit gaps are: countries report them with a CCyB decision, so the dates differ."""
    df = ccyb_in_force(ccyb_df, today)
    if df.empty or "credit_gap_date" not in df.columns:
        return ""
    df = df.dropna(subset=["credit_gap", "credit_gap_date"])
    if df.empty:
        return ""
    today = pd.Timestamp(today) if today is not None else pd.Timestamp.now().normalize()
    old = df[df["credit_gap_date"] < today - pd.DateOffset(years=2)].sort_values(["credit_gap_date", "country"])
    text = (
        "Countries report the credit gap together with a CCyB decision, so the gaps are of different dates: "
        f"from {df['credit_gap_date'].min():%B %Y} to {df['credit_gap_date'].max():%B %Y}."
    )
    if not old.empty:
        first = old.iloc[0]
        text += (
            f" {len(old)} of {len(df)} are more than two years old (grey in the chart); "
            f"the oldest is that of {first['country']}."
        )
    return text


def ccyb_changes_text(ccyb_df: Optional[pd.DataFrame], today=None) -> str:
    """
    Which countries changed the CCyB in the last 12 months, and what is announced.

    Written as complete lists with a count, so a text cannot turn a high rate into an increase.
    """
    today = pd.Timestamp(today) if today is not None else pd.Timestamp.now().normalize()
    points = ccyb_change_only_points(ccyb_df)
    if points.empty:
        return ""
    points["before"] = points.groupby("country")["rate"].shift().fillna(0.0)
    recent = points[
        (points["date"] > today - pd.DateOffset(years=1)) & (points["date"] <= today)
        & (points["rate"] != points["before"])
    ].sort_values("date")

    def describe(df):
        return "; ".join(
            f"{r.country} from {r.before:g}% to {r.rate:g}% on {r.date:%Y-%m-%d}" for r in df.itertuples()
        ) or "none"

    raised = recent[recent["rate"] > recent["before"]]
    lowered = recent[recent["rate"] < recent["before"]]
    total = points["country"].nunique()
    text = (
        f"CCyB increases that took effect in the last 12 months ({raised['country'].nunique()} of {total} countries): "
        f"{describe(raised)}.\n"
        f"CCyB decreases that took effect in the last 12 months ({lowered['country'].nunique()} of {total} countries): "
        f"{describe(lowered)}.\n"
        "All other countries left their rate unchanged.\n"
    )
    announced = ccyb_announced(ccyb_df, today).sort_values("date")
    listed = "; ".join(f"{r.country} {r.rate:g}% from {r.date:%Y-%m-%d}" for r in announced.itertuples()) or "none"
    return text + f"Announced CCyB rates that do NOT apply yet: {listed}."


def ccyb_announced_note(ccyb_df: Optional[pd.DataFrame], today=None) -> str:
    """One sentence for the page, next to charts that show the rates in force."""
    announced = ccyb_announced(ccyb_df, today)
    if announced.empty:
        return ""
    listed = "; ".join(
        f"{r.country} {r.rate:g}% from {r.date:%Y-%m-%d}" for r in announced.sort_values("date").itertuples()
    )
    return f"CCyB rates in force. Announced, not in force yet: {listed}."


def prepare_ccyb_decisions(ccyb_full: Optional[pd.DataFrame], analyzer) -> pd.DataFrame:
    """
    Returns a formatted CCyB decisions dataframe ready for rendering.
    Expects ETL columns: iso2, decision_date, date, rate, justification
    
    Adds:
    - Decision type (increase / decrease / release / maintain)
    - Previous rate
    - Rate change
    """
    if ccyb_full is None or ccyb_full.empty:
        return pd.DataFrame()

    # Sort by decision date and get latest 10 decisions
    temp = ccyb_full.sort_values(["decision_date", "date"], ascending=[False, False]).head(10).copy()
    req = ["iso2", "decision_date", "date", "rate", "justification"]
    ccyb_decisions = temp[[c for c in req if c in temp.columns]].copy()

    # Calculate previous rate and decision type for each decision
    if not ccyb_decisions.empty:
        ccyb_decisions['previous_rate'] = None
        ccyb_decisions['decision_type'] = None
        ccyb_decisions['rate_change'] = None
        
        for idx, row in ccyb_decisions.iterrows():
            # Try both iso2 and country columns
            country_iso2 = row.get('iso2')
            country_name = row.get('country') if 'country' in row else None
            current_date = pd.to_datetime(row.get('date'), errors='coerce')
            current_rate = float(row.get('rate', 0)) if pd.notna(row.get('rate')) else 0.0
            
            if (country_iso2 or country_name) and pd.notna(current_date):
                # Find previous decision for the same country before this date
                if country_iso2 and 'iso2' in ccyb_full.columns:
                    country_filter = ccyb_full['iso2'] == country_iso2
                elif country_name and 'country' in ccyb_full.columns:
                    country_filter = ccyb_full['country'] == country_name
                else:
                    continue
                
                country_data = ccyb_full[
                    country_filter &
                    (pd.to_datetime(ccyb_full['date'], errors='coerce') < current_date)
                ].sort_values('date', ascending=False)
                
                if not country_data.empty:
                    previous_rate = float(country_data.iloc[0].get('rate', 0)) if pd.notna(country_data.iloc[0].get('rate')) else 0.0
                    ccyb_decisions.at[idx, 'previous_rate'] = previous_rate
                    
                    # Calculate rate change
                    rate_change = current_rate - previous_rate
                    ccyb_decisions.at[idx, 'rate_change'] = rate_change
                    
                    # Determine decision type
                    if rate_change > 0:
                        if current_rate > 0 and previous_rate == 0:
                            decision_type = "Activation"
                        else:
                            decision_type = "Increase"
                    elif rate_change < 0:
                        if current_rate == 0 and previous_rate > 0:
                            decision_type = "Release"
                        else:
                            decision_type = "Decrease"
                    else:
                        decision_type = "Maintain"
                    
                    ccyb_decisions.at[idx, 'decision_type'] = decision_type
                else:
                    # First decision for this country or no previous data
                    if current_rate > 0:
                        ccyb_decisions.at[idx, 'decision_type'] = "Activation"
                        ccyb_decisions.at[idx, 'previous_rate'] = 0.0
                        ccyb_decisions.at[idx, 'rate_change'] = current_rate
                    else:
                        ccyb_decisions.at[idx, 'decision_type'] = "Maintain"
                        ccyb_decisions.at[idx, 'previous_rate'] = 0.0
                        ccyb_decisions.at[idx, 'rate_change'] = 0.0

    for col in ["decision_date", "date"]:
        if col in ccyb_decisions.columns:
            ccyb_decisions[col] = pd.to_datetime(ccyb_decisions[col]).dt.strftime("%Y-%m-%d")

    if not ccyb_decisions.empty and "justification" in ccyb_decisions.columns:
        logger.info("   -> CCyB AI keywords generation...")
        raw_justs = ccyb_decisions["justification"].fillna("").astype(str).tolist()
        if any(len(j.strip()) > 5 for j in raw_justs):
            ccyb_decisions["justification"] = analyzer.extract_keywords(raw_justs, "justification")
        else:
            logger.warning("   -> No substantial justification text found to process.")

    # Format rate columns
    if 'previous_rate' in ccyb_decisions.columns:
        ccyb_decisions['previous_rate'] = ccyb_decisions['previous_rate'].apply(
            lambda x: f"{x:.2f}%" if pd.notna(x) and x is not None else "N/A"
        )
    
    if 'rate_change' in ccyb_decisions.columns:
        ccyb_decisions['rate_change'] = ccyb_decisions['rate_change'].apply(
            lambda x: f"{x:+.2f}%" if pd.notna(x) and x is not None else "N/A"
        )
    
    if 'rate' in ccyb_decisions.columns:
        ccyb_decisions['rate'] = ccyb_decisions['rate'].apply(
            lambda x: f"{x:.2f}%" if pd.notna(x) and x is not None else "N/A"
        )

    ccyb_decisions.columns = [c.upper() for c in ccyb_decisions.columns]
    return ccyb_decisions.rename(
        columns={
            "ISO2": "COUNTRY",
            "DECISION_DATE": "ANNOUNCEMENT",
            "DATE": "IMPLEMENTATION",
            "RATE": "NEW_RATE",
            "PREVIOUS_RATE": "PREVIOUS_RATE",
            "DECISION_TYPE": "DECISION",
            "RATE_CHANGE": "CHANGE",
            "JUSTIFICATION": "JUSTIFICATION",
        }
    )

