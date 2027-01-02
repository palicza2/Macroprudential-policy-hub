"""
DTI/LTI Items Builder.
Builds DTI/LTI candidate items from ESRB BBM data.
"""

import pandas as pd

from ..matrix_builder import RENAME_MAP

# EU + EEA (NO, IS, LI) + UK
EU_ISO2 = {
    "AT", "BE", "BG", "HR", "CY", "CZ", "DK", "EE", "FI", "FR", "DE", "GR", "HU", "IE", "IT", 
    "LV", "LT", "LU", "MT", "NL", "PL", "PT", "RO", "SK", "SI", "ES", "SE",
    "NO", "IS", "LI", "GB"  # EEA countries + UK
}


def build_dti_lti_items(bbm_full: pd.DataFrame) -> list[dict]:
    """
    Build DTI/LTI candidate items from ESRB BBM data (EU + EEA + UK, Active only).
    
    Only the ESRB's own type counts. Looking for the words in the descriptions took a loan-service-to-income
    ratio for an LTI limit, and a text about LTV that mentions LTI for the LTI text.
    """
    if bbm_full is None or bbm_full.empty:
        return []

    df = bbm_full.copy()
    if "active_status" in df.columns:
        df = df[df["active_status"].astype(str) == "Active"].copy()

    df["measure_short"] = df["measure_type"].astype(str).map(lambda x: RENAME_MAP.get(x, x))
    df["iso2"] = df.get("iso2").astype(str)
    df = df[df["iso2"].isin(EU_ISO2)].copy()
    
    df = df[df["measure_short"].isin(["DTI", "LTI"])]
    
    if df.empty:
        return []

    items: list[dict] = []
    for _, row in df.iterrows():
        items.append(
            {
                "iso2": str(row.get("iso2", "")).strip(),
                "country": str(row.get("country", "")).strip(),
                "measure_short": str(row.get("measure_short", "")).strip(),
                "description": str(row.get("description", "")).strip(),
                "status": str(row.get("status", "")).strip() if "status" in row else "",
                "related_links": str(row.get("Related links", "")).strip() if "Related links" in df.columns else "",
            }
        )
    return items
