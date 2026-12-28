from __future__ import annotations

import logging
from typing import Optional, Tuple

import pandas as pd

from utils.dataframe import is_in_force

logger = logging.getLogger(__name__)


def syrb_in_force(syrb_df: pd.DataFrame) -> pd.DataFrame:
    """Newest in-force SyRB rate above zero for each country and exposure."""
    if syrb_df is None or syrb_df.empty:
        return pd.DataFrame()
    # The newest entry decides, also when it sets the buffer to 0%
    newest = syrb_df[is_in_force(syrb_df["status"])].sort_values("date").groupby(["iso2", "exposure_type"]).tail(1)
    return (
        newest[newest["rate_numeric"] > 0]
        .sort_values(["iso2", "exposure_type"])
        .reset_index(drop=True)
    )


def start_dates(df: pd.DataFrame) -> pd.Series:
    """Start dates as text. The ESRB does not say when a rate read from its overview started."""
    dates = pd.to_datetime(df["date"]).dt.strftime("%Y-%m-%d")
    if "rate_seen" not in df.columns:
        return dates
    seen = pd.to_datetime(df["rate_seen"])
    return dates.where(seen.isna(), dates + " (rate changed later, by " + seen.dt.strftime("%Y-%m-%d") + ")")


def syrb_current_status(country_syrb: pd.DataFrame) -> Optional[dict]:
    """SyRB block of a country profile. `assets/supabase-client.js` (syrbStatus) repeats this rule."""
    df = syrb_in_force(country_syrb)
    if df.empty:
        return None
    if "rate_min" not in df.columns:
        df["rate_min"] = df["rate_numeric"]
    df = df.sort_values("date")
    general = df[df["syrb_type"] == "General"].tail(1)
    first = general.iloc[0] if not general.empty else None
    return {
        "rate": float(first["rate_numeric"]) if first is not None else 0.0,
        "rate_min": float(first["rate_min"]) if first is not None else 0.0,
        "date": first["date"] if first is not None else None,
        "type": "General" if first is not None else "Sectoral",
        "status": "Active",
        "ssyrb": [
            {"exposure": r["exposure_type"], "rate": float(r["rate_numeric"]), "rate_min": float(r["rate_min"]), "date": r["date"]}
            for _, r in df[df["syrb_type"] != "General"].iterrows()
        ],
    }


def recent_entries_text(df: pd.DataFrame, name: str, describe, today=None) -> str:
    """Complete list of ESRB entries dated in the last 12 months, so older ones are not called recent."""
    if df is None or df.empty:
        return ""
    today = pd.Timestamp(today) if today is not None else pd.Timestamp.now().normalize()
    dates = pd.to_datetime(df["date"], errors="coerce")
    recent = df[(dates > today - pd.DateOffset(years=1)) & (dates <= today)].assign(date=dates).sort_values("date")
    listed = "; ".join(
        f"{row['country']}, {describe(row)}: "
        + ("applies from" if applies and row.get("rate_numeric") != 0
           else "set to 0%, so it ended, on" if applies else "listed as no longer in force, start date")
        + f" {row['date']:%Y-%m-%d}"
        for (_, row), applies in zip(recent.iterrows(), is_in_force(recent["status"]))
    )
    return (
        f"{name} changes dated in the last 12 months, complete list: {listed or 'none'}. Everything else is older. "
        "An entry may amend an older measure, so write 'applies from', not 'introduced'."
    )


def syrb_changes_text(syrb_df: Optional[pd.DataFrame], today=None) -> str:
    def describe(row):
        text = f"{row['exposure_type']} buffer"
        if row["rate_numeric"] <= 0:
            return text
        low = row.get("rate_min", row["rate_numeric"])
        text += f" of {low:g}-{row['rate_numeric']:g}%" if low < row["rate_numeric"] else f" of {row['rate_numeric']:g}%"
        # A renewal at the same rate is not a change for banks, unless it covers more loans
        if row.get("replaced_rate") != row["rate_numeric"]:
            return text
        return text + (" (same rate as before, extended to more exposures)" if row.get("wider_scope")
                       else " (renewal of a buffer at the same rate)")

    # Entries replaced by a newer one are not a change of their own
    listed = syrb_df[~syrb_df["status"].astype(str).str.contains("replaced")] if syrb_df is not None and not syrb_df.empty else syrb_df
    return recent_entries_text(listed, "SyRB", describe, today)


def bbm_changes_text(bbm_df: Optional[pd.DataFrame], today=None) -> str:
    return recent_entries_text(bbm_df, "Borrower-based measure", lambda r: r["measure_type"], today)


def prepare_syrb_tables(syrb_full: Optional[pd.DataFrame], analyzer) -> Tuple[pd.DataFrame, pd.DataFrame]:
    """
    Returns (active_syrb, syrb_decisions) formatted for rendering.
    """
    if syrb_full is None or syrb_full.empty:
        return pd.DataFrame(), pd.DataFrame()

    today = pd.Timestamp.now()
    cols_needed = ["date", "iso2", "syrb_type", "exposure_type", "rate_text", "description"]

    syrb_decisions = syrb_full.sort_values("date", ascending=False).head(10).copy()
    # Status shows that a rate in this list may have ended
    syrb_decisions["date"] = start_dates(syrb_decisions)
    syrb_decisions = syrb_decisions[[c for c in cols_needed + ["status"] if c in syrb_decisions.columns]]

    announced = (syrb_full["date"] > today) & ~syrb_full["status"].astype(str).str.contains(
        "Deactivated|Revoked|No longer", case=False, na=False
    )
    mask_active = is_in_force(syrb_full["status"]) | announced

    df_active = syrb_full[mask_active].sort_values("date", ascending=False)
    active_syrb = df_active.groupby(["iso2", "exposure_type"]).head(1).copy()
    if "rate_numeric" in active_syrb.columns:
        # The rate column is worked out in etl.py from the ESRB files
        active_syrb = active_syrb[active_syrb["rate_numeric"] > 0].copy()

    active_syrb["date"] = start_dates(active_syrb)
    active_syrb = active_syrb[[c for c in cols_needed if c in active_syrb.columns]]

    def enrich(df: pd.DataFrame, label: str) -> pd.DataFrame:
        if df is None or df.empty:
            return pd.DataFrame()
        logger.info(f"   -> SyRB AI cleaning ({label})...")
        df["description"] = analyzer.extract_keywords(df["description"].astype(str).tolist(), "targeted risk or background")
        df.columns = [c.upper() for c in df.columns]
        return df.rename(
            columns={
                "DATE": "EFFECTIVE FROM",
                "ISO2": "COUNTRY",
                "SYRB_TYPE": "TYPE",
                "RATE_TEXT": "RATE",
                "DESCRIPTION": "DETAILS",
            }
        )

    return enrich(active_syrb, "Active"), enrich(syrb_decisions, "Decisions")

