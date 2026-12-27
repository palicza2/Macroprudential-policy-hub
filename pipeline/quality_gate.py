"""Checks that stop the pipeline before incomplete output is cached or published."""
from __future__ import annotations

from typing import Any, Dict

REQUIRED_TABLES = ("ccyb_df", "syrb_df", "bbm_df", "osii_df", "latest_ccyb_df", "latest_syrb_df")

REQUIRED_ANALYSES = (
    "executive_summary",
    "ccyb_section_summary",
    "syrb_section_summary",
    "bbm_section_summary",
    "capital_overall_section_summary",
)


class QualityGateError(RuntimeError):
    """Raised when output is too incomplete to publish."""


def check_tables(data: Dict[str, Any]) -> None:
    """Fail if a core table is missing or empty (usually a parser error)."""
    empty = [k for k in REQUIRED_TABLES if data.get(k) is None or len(data[k]) == 0]
    if empty:
        raise QualityGateError(f"Core tables are empty: {', '.join(empty)}")


def check_analyses(analyses: Dict[str, Any]) -> None:
    """Fail if a headline AI text is missing or any AI task fell back to 'N/A'."""
    missing = [k for k in REQUIRED_ANALYSES if not str(analyses.get(k) or "").strip()]
    failed = [k for k, v in analyses.items() if isinstance(v, str) and v.strip() == "N/A"]
    bad = sorted(set(missing + failed))
    if bad:
        raise QualityGateError(f"{len(bad)} AI texts are missing: {', '.join(bad[:10])}")
