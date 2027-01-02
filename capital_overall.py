from __future__ import annotations

from typing import Dict

import pandas as pd

from utils.countries import NAMES
from utils.dataframe import ccyb_in_force, is_in_force


def build_capital_overall_df(
    *,
    ccyb_df: pd.DataFrame | None,
    syrb_df: pd.DataFrame | None,
    osii_df: pd.DataFrame | None,
    ccob_rate: float = 2.5,
) -> pd.DataFrame:
    """
    Per-country overall capital buffer components:
    - CCoB: constant (default 2.5)
    - CCyB: rate in force today (announced rates that have not started are left out)
    - GSII/O-SII: max rate per country (from capital-based measures workbook)
    - SyRB: max GENERAL SyRB per country, measures in force only
    - sSyRB: max SECTORAL SyRB per country, measures in force only
    - TOTAL: all of these without sSyRB, which covers only some exposures. The ESRB leaves it out as well.
    """
    out = pd.DataFrame()

    # --- CCyB (rate in force) ---
    ccyb_series = pd.Series(dtype=float)
    if ccyb_df is not None and not ccyb_df.empty:
        latest = ccyb_in_force(ccyb_df).dropna(subset=["iso2"])
        ccyb_series = pd.to_numeric(latest.get("rate"), errors="coerce").fillna(0.0)
        ccyb_series.index = latest["iso2"].astype(str).values

    # --- SyRB (general vs sectoral max) ---
    syrb_general = pd.Series(dtype=float)
    syrb_sectoral = pd.Series(dtype=float)
    if syrb_df is not None and not syrb_df.empty:
        df = syrb_df.copy()
        df["date"] = pd.to_datetime(df.get("date"), errors="coerce")
        if "status" in df.columns:
            df = df[is_in_force(df["status"])].copy()
        df["rate_numeric"] = pd.to_numeric(df.get("rate_numeric"), errors="coerce").fillna(0.0)
        df = df[df["rate_numeric"] > 0].copy()
        df["iso2"] = df.get("iso2").astype(str)

        # The ETL tags syrb_type as General vs Sectoral
        if "syrb_type" in df.columns:
            gen = df[df["syrb_type"].astype(str).str.contains("General", case=False, na=False)]
            sec = df[df["syrb_type"].astype(str).str.contains("Sectoral", case=False, na=False)]
        else:
            # fallback heuristic: exposure_type contains 'General'
            gen = df[df.get("exposure_type", "").astype(str).str.contains("General", case=False, na=False)]
            sec = df[~df.get("exposure_type", "").astype(str).str.contains("General", case=False, na=False)]

        syrb_general = gen.groupby("iso2")["rate_numeric"].max() if not gen.empty else pd.Series(dtype=float)
        syrb_sectoral = sec.groupby("iso2")["rate_numeric"].max() if not sec.empty else pd.Series(dtype=float)

    # --- GSII/O-SII: highest of O-SII or G-SII buffer per country, in percent ---
    osii_series = pd.Series(dtype=float)
    if osii_df is not None and not osii_df.empty and "iso2" in osii_df.columns:
        df = osii_df.copy()
        df["iso2"] = df["iso2"].astype(str)
        if "status" in df.columns:
            status_str = df["status"].astype(str)
            mask_active = ~status_str.str.contains("Revoked|Deactivated|Expired|No longer", case=False, na=False)
            df = df[mask_active].copy()
        gsii = pd.to_numeric(df.get("gsii_rate"), errors="coerce").fillna(0.0)
        osii = pd.to_numeric(df.get("osii_rate"), errors="coerce").fillna(0.0)
        df["effective_rate"] = gsii.combine(osii, max)
        if (df["effective_rate"] == 0).all() and "rate_numeric" in df.columns:
            df["effective_rate"] = pd.to_numeric(df["rate_numeric"], errors="coerce").fillna(0.0)
        osii_series = df.groupby("iso2")["effective_rate"].max()

    # union of iso2s
    countries = sorted(set(ccyb_series.index) | set(syrb_general.index) | set(syrb_sectoral.index) | set(osii_series.index))
    if not countries:
        return pd.DataFrame(columns=["ISO2", "CCoB", "CCyB", "GSII/O-SII", "SyRB", "sSyRB", "TOTAL"])

    out = pd.DataFrame({"ISO2": countries})
    out["CCoB"] = float(ccob_rate)
    out["CCyB"] = out["ISO2"].map(ccyb_series).fillna(0.0)
    out["GSII/O-SII"] = out["ISO2"].map(osii_series).fillna(0.0)
    out["SyRB"] = out["ISO2"].map(syrb_general).fillna(0.0)
    out["sSyRB"] = out["ISO2"].map(syrb_sectoral).fillna(0.0)
    out["TOTAL"] = out[["CCoB", "CCyB", "GSII/O-SII", "SyRB"]].sum(axis=1)
    
    # Validáció: 3% feletti értékek ellenőrzése
    import logging
    logger = logging.getLogger(__name__)
    high_total = out[out["TOTAL"] > 3.0]
    if not high_total.empty:
        for _, row in high_total.iterrows():
            logger.warning(
                f"High total capital buffer detected for {row['ISO2']}: "
                f"TOTAL={row['TOTAL']:.2f}% (CCoB={row['CCoB']:.2f}%, CCyB={row['CCyB']:.2f}%, "
                f"GSII/O-SII={row['GSII/O-SII']:.2f}%, SyRB={row['SyRB']:.2f}%, sSyRB={row['sSyRB']:.2f}%)"
            )
            # Ha SyRB > 10%, valószínűleg formátum hiba
            if row["SyRB"] > 10.0:
                logger.error(f"  -> SyRB={row['SyRB']:.2f}% seems too high, possible format error!")
            if row["sSyRB"] > 10.0:
                logger.error(f"  -> sSyRB={row['sSyRB']:.2f}% seems too high, possible format error!")
    
    out = out.sort_values(["TOTAL", "ISO2"], ascending=[False, True]).reset_index(drop=True)
    return out


def totals_above_any_bank(capital_df: pd.DataFrame, osii_df: pd.DataFrame) -> Dict[str, float]:
    """
    Countries where no bank has the highest rate of every buffer, with the highest total of a single bank.

    The ESRB gives each bank's combined requirement. Its overview can be a quarter old, so today's CCyB replaces the one in it.
    """
    if capital_df is None or osii_df is None or "combined_rate" not in osii_df.columns:
        return {}
    banks = osii_df.assign(rest=pd.to_numeric(osii_df["combined_rate"]) - pd.to_numeric(osii_df["bank_ccyb"]))
    highest = capital_df["ISO2"].map(banks.groupby("iso2")["rest"].max()) + capital_df["CCyB"]
    lower = capital_df["TOTAL"] - highest > 0.005
    return dict(zip(capital_df["ISO2"][lower], highest[lower].round(2)))


def capital_note(capital_df: pd.DataFrame, osii_df: pd.DataFrame) -> str:
    """How to read the total, for the page."""
    note = (
        "TOTAL adds the highest rate of each buffer that covers all exposures, so it is the most a bank can face. "
        "Sectoral buffers (sSyRB) cover only some exposures. They are shown next to the total (diamonds in the chart) and are not part of it."
    )
    lower = totals_above_any_bank(capital_df, osii_df)
    if lower:
        listed = ", ".join(f"{NAMES.get(iso2, iso2)} ({rate:g}%)" for iso2, rate in sorted(lower.items()))
        note += f" Where no bank has the highest rate of every buffer, the highest total of a single bank is lower: {listed}."
    return note
