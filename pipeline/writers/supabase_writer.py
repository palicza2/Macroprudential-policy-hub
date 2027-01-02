"""
Supabase Writer Module.
Handles writing data to Supabase during pipeline execution.
"""

import math
import logging
import os
import re
from datetime import datetime
import pandas as pd
import numpy as np
from typing import Dict, Any, Callable, Optional, List
from pathlib import Path

import httpx
from postgrest.exceptions import APIError
from supabase import create_client

from country_profiles.profile_mapper import RETIRED_AI_FIELDS

logger = logging.getLogger(__name__)

# Import from archived supabase_migration (still in use)
# TODO: Refactor to remove dependency on archived module
import sys
_base_dir = Path(__file__).parent.parent.parent
_archive_dir = _base_dir / "archive"
if _archive_dir.exists():
    sys.path.insert(0, str(_archive_dir))
try:
    from supabase_migration.config import SupabaseConfig
    from supabase_migration.transformers import (
        transform_ccyb_data,
        transform_syrb_data,
        transform_bbm_data,
        transform_osii_data,
        transform_dti_lti_data,
        transform_ltv_data,
        transform_countries,
    )
except ImportError:
    logger.warning("supabase_migration module not found in archive. Some features may not work.")
    SupabaseConfig = None
    transform_ccyb_data = None
    transform_syrb_data = None
    transform_bbm_data = None
    transform_osii_data = None
    transform_dti_lti_data = None
    transform_ltv_data = None
    transform_countries = None


def _now_iso() -> str:
    """Return current UTC time as ISO string for Supabase timestamptz."""
    return datetime.utcnow().isoformat(timespec="seconds") + "Z"


def _sanitize_for_json(obj: Any) -> Any:
    """
    Replace NaN, Inf, and -Inf with None so records are JSON-serializable.
    Supabase/PostgREST rejects float('nan') in request bodies.
    """
    if obj is None:
        return None
    if isinstance(obj, dict):
        return {k: _sanitize_for_json(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_sanitize_for_json(v) for v in obj]
    if isinstance(obj, (int, str, bool)):
        return obj
    if isinstance(obj, (float, np.floating)):
        if math.isnan(obj) or math.isinf(obj):
            return None
        return float(obj)
    if isinstance(obj, (np.integer, np.bool_)):
        return int(obj)
    if pd.isna(obj):
        return None
    return obj


_SECRET_ENV = ("SUPABASE_SERVICE_KEY", "SUPABASE_KEY", "SUPABASE_DB_PASSWORD")
_SECRET_TEXT = re.compile(r"\b\w+://\S+|\beyJ[\w.-]+|\bsb_(?:secret|publishable)_[\w-]+")
_PAGE = 1000  # the most rows the database returns at once
_NO_MATCHING_KEY = "42P10"  # Postgres: no unique constraint matches the ON CONFLICT columns


def short_error(error: Exception, limit: int = 200) -> str:
    """One line for the run report and the log summary, without keys or URLs."""
    text = getattr(error, "message", None) or str(error) or type(error).__name__
    for name in _SECRET_ENV:
        secret = os.getenv(name, "").strip()
        if secret:
            text = text.replace(secret, "[removed]")
    return " ".join(_SECRET_TEXT.sub("[removed]", text).split())[:limit]


class SupabaseWriter:
    """Writes pipeline data to Supabase. Each table is written on its own; `report()` tells how it went."""
    
    def __init__(self, enabled: bool = None):
        """
        Initialize Supabase writer.
        
        Args:
            enabled: Whether Supabase writing is enabled. If None, checks ENABLE_SUPABASE env var.
        """
        if enabled is None:
            enabled = os.getenv("ENABLE_SUPABASE", "false").lower() in ("true", "1", "yes")
        
        self.enabled = enabled
        self.requested = bool(enabled)
        self.written: Dict[str, int] = {}
        self.failed: Dict[str, str] = {}
        self.offline = False
        
        if self.enabled:
            try:
                if SupabaseConfig is None:
                    raise RuntimeError("supabase_migration module not found")
                config = SupabaseConfig()
                # Use service key for writes
                if config.service_key:
                    self.client = create_client(config.url, config.service_key)
                    logger.info("Supabase writer initialized with service role key")
                else:
                    logger.warning("ENABLE_SUPABASE is True but SUPABASE_SERVICE_KEY not found. Using anon key (may fail with RLS).")
                    self.client = create_client(config.url, config.anon_key)
                self.config = config
            except Exception as e:
                self.failed["connection"] = short_error(e)
                logger.error("Failed to initialize Supabase writer: %s", self.failed["connection"])
                logger.warning("Disabling Supabase writer. Pipeline will continue without Supabase writes.")
                self.enabled = False
                self.client = None
        else:
            self.client = None
            self.config = None
            logger.info("Supabase writer disabled (ENABLE_SUPABASE=false or not set)")
    
    def is_enabled(self) -> bool:
        """Check if Supabase writing is enabled."""
        return self.enabled and self.client is not None
    
    def report(self) -> Dict[str, Any]:
        """Rows written and errors per table. `enabled` is what was asked for, also if the start failed."""
        return {"enabled": self.requested, "written": dict(self.written), "failed": dict(self.failed)}

    def _write_table(self, table: str, write: Callable[[], int]) -> Optional[int]:
        """Run one table's write. An error is recorded and does not stop the other tables or the pipeline."""
        logger.info("Writing %s to Supabase...", table)
        try:
            if self.offline:
                raise RuntimeError("database cannot be reached")
            count = write()
            if not count:
                raise RuntimeError("no usable rows in the source data")
        except Exception as e:
            # A paused project: do not wait for a timeout per table
            self.offline = self.offline or isinstance(e, httpx.TransportError)
            self.failed[table] = short_error(e)
            logger.error("Error writing %s to Supabase: %s", table, self.failed[table])
            return None
        self.written[table] = count
        logger.info("  -> %s rows written to %s", count, table)
        return count

    def _upsert(self, table: str, records: List[Dict[str, Any]], **options) -> int:
        if not records:
            return 0
        response = self.client.table(table).upsert(_sanitize_for_json(records), **options).execute()
        return len(response.data) if response.data else len(records)

    def _sync(self, table: str, records: List[Dict[str, Any]], key: List[str]) -> int:
        """Upsert `records`, then delete the rows whose key is no longer among them (removed or moved at the source)."""
        count = self._upsert(table, records, on_conflict=",".join(key))
        if not count:
            return 0

        def key_of(row):
            return tuple(None if row.get(k) is None or pd.isna(row[k]) else str(row[k]) for k in key)

        current = {key_of(r) for r in records}
        stale, start = [], 0
        while True:
            page = self.client.table(table).select(",".join(["id", *key])).order("id").range(
                start, start + _PAGE - 1).execute().data
            stale += [row["id"] for row in page if key_of(row) not in current]
            if len(page) < _PAGE:
                break
            start += _PAGE
        for i in range(0, len(stale), 100):
            self.client.table(table).delete().in_("id", stale[i:i + 100]).execute()
        if stale:
            logger.info("  -> %s rows removed from %s: not in the source any more", len(stale), table)
        return count

    def _upsert_ccyb(self, records: List[Dict[str, Any]]) -> int:
        """
        Write every CCyB decision. A rate can be revised before it starts, so one start
        date may have several decisions; the readers let the latest one win.

        Without migration 021 the table holds one row per start date: then the latest decision is kept.
        """
        if not records:
            return 0
        df = pd.DataFrame(records)
        key = ["country_iso2", "effective_date", "decision_date"]
        # Of two rows with the same key the last one counts, as in ccyb_schedule. A missing
        # decision date is a value of its own here and in the constraint (NULLS NOT DISTINCT).
        unique = df.drop_duplicates(subset=key, keep="last")
        conflicts = len(df.drop_duplicates()) - len(unique)
        if conflicts:
            logger.warning("%s CCyB rows share country, start and decision date but differ; the last one is kept", conflicts)
        try:
            return self._sync("ccyb_decisions", unique.to_dict("records"), key)
        except APIError as e:
            if e.code != _NO_MATCHING_KEY:
                raise
        logger.warning("Migration 021 is not applied: writing only the latest CCyB decision per start date")
        decided = unique["decision_date"].where(unique["decision_date"].notna(), unique["effective_date"])
        latest = unique.assign(_decided=decided).sort_values("_decided", kind="stable")
        latest = latest.drop_duplicates(subset=key[:2], keep="last").drop(columns="_decided")
        return self._sync("ccyb_decisions", latest.to_dict("records"), key[:2])

    def _replace_rows(self, table: str, records: List[Dict[str, Any]]) -> int:
        """
        Make `records` the full content of a table that has no natural key.

        New rows go in first and older ones are removed only after that succeeds,
        so a failed insert leaves the previous data in place.
        """
        if not records:
            return 0
        records = _sanitize_for_json(records)
        inserted = self.client.table(table).insert(records).execute().data or []
        if len(inserted) != len(records):
            raise RuntimeError(f"{table}: inserted {len(inserted)} of {len(records)} rows; old rows kept")
        self.client.table(table).delete().lt("id", min(row["id"] for row in inserted)).execute()
        return len(inserted)

    def write_etl_data(
        self,
        ccyb_df: Optional[pd.DataFrame] = None,
        syrb_df: Optional[pd.DataFrame] = None,
        bbm_df: Optional[pd.DataFrame] = None,
        osii_df: Optional[pd.DataFrame] = None,
    ) -> Dict[str, int]:
        """
        Write ETL data to Supabase.
        
        Returns:
            Dictionary with counts of written records per table.
        """
        if not self.is_enabled():
            return {}
        
        def frame(df):
            return df if df is not None else pd.DataFrame()

        def write_countries():
            records = transform_countries(frame(ccyb_df), frame(syrb_df), frame(bbm_df), frame(osii_df))
            return self._upsert("countries", records)

        # Parent of the foreign keys. If it fails, the other tables are still tried: the countries
        # are normally there from earlier builds, and if one is missing the database rejects the table.
        writes = {"countries": ("countries", write_countries)}
        if not frame(ccyb_df).empty:
            writes["ccyb"] = ("ccyb_decisions", lambda: self._upsert_ccyb(transform_ccyb_data(ccyb_df)))
        if not frame(syrb_df).empty:
            writes["syrb"] = ("syrb_measures", lambda: self._replace_rows("syrb_measures", transform_syrb_data(syrb_df)))
        if not frame(bbm_df).empty:
            writes["bbm"] = ("bbm_measures", lambda: self._replace_rows("bbm_measures", transform_bbm_data(bbm_df)))
        if not frame(osii_df).empty:
            writes["osii"] = ("osii_banks", lambda: self._replace_rows("osii_banks", transform_osii_data(osii_df)))

        # Snapshots and trends are materialized views (mv_*); database triggers
        # refresh them whenever the tables above change.
        return self._write_all(writes)

    def _write_all(self, writes: Dict[str, Any]) -> Dict[str, int]:
        """Run {result name: (table, write)} and return the row counts of those that worked."""
        counts = {name: self._write_table(table, write) for name, (table, write) in writes.items()}
        return {name: count for name, count in counts.items() if count is not None}
    
    def write_bbm_structured_data(
        self,
        dti_lti_df: Optional[pd.DataFrame] = None,
        ltv_df: Optional[pd.DataFrame] = None,
    ) -> Dict[str, int]:
        """
        Write structured BBM data (DTI/LTI and LTV) to Supabase.
        
        Returns:
            Dictionary with counts of written records per table.
        """
        if not self.is_enabled():
            return {}
        
        def sync_unique(table, records, key):
            unique = pd.DataFrame(records).drop_duplicates(subset=key) if records else pd.DataFrame()
            return self._sync(table, unique.to_dict("records"), key)

        writes = {}
        if dti_lti_df is not None and not dti_lti_df.empty:
            writes["dti_lti"] = ("dti_lti_rules", lambda: sync_unique(
                "dti_lti_rules", transform_dti_lti_data(dti_lti_df), ["country_iso2", "measure_code"]))
        if ltv_df is not None and not ltv_df.empty:
            writes["ltv"] = ("ltv_rules", lambda: sync_unique(
                "ltv_rules", transform_ltv_data(ltv_df), ["country_iso2"]))
        return self._write_all(writes)

    def write_institutional_setup(self, countries_data: Dict[str, Any]) -> int:
        """
        Upsert AI-generated institutional setup (ai_description)
        to the institutional_setup table. Requires migration 015 and existing rows.
        
        Args:
            countries_data: Dict mapping country name to profile data with institutional_setup
            
        Returns:
            Number of records updated. A rejected row does not stop the others.
        """
        if not self.is_enabled() or not countries_data:
            return 0
        
        count = 0
        errors = {}
        for country_name, profile in countries_data.items():
            try:
                inst = profile.get("institutional_setup")
                if not inst or not isinstance(inst, dict):
                    continue
                iso2 = profile.get("iso2") or inst.get("country_iso2")
                if not iso2:
                    continue

                # Build update record (AI columns + base fields if present)
                record = {
                    "country_iso2": iso2,
                    "ai_description": inst.get("ai_description") or None,
                    **dict.fromkeys(RETIRED_AI_FIELDS),  # clears what older builds stored
                    "ai_generated_at": _now_iso() if inst.get("ai_description") else None,
                }
                # Include base fields for upsert (in case row doesn't exist yet)
                for k in ("macroprudential_authority", "designated_authority", "institutional_model",
                          "legal_basis", "decision_making_body", "relationship_to_cb", "key_regulations", "source_url"):
                    if k in inst and inst[k] is not None:
                        record[k] = inst[k]

                record = _sanitize_for_json(record)

                self.client.table("institutional_setup").upsert(
                    record,
                    on_conflict="country_iso2"
                ).execute()
                count += 1
            except httpx.TransportError as e:
                # The database cannot be reached: do not wait for a timeout per country
                errors[country_name] = e
                break
            except Exception as e:
                errors[country_name] = e

        if count:
            self.written["institutional_setup"] = count
            logger.info(f"  -> {count} institutional_setup AI records written")
        if errors:
            country_name, first = next(iter(errors.items()))
            self.failed["institutional_setup"] = f"{len(errors)} rows failed, first {country_name}: {short_error(first)}"
            logger.error("Error writing institutional_setup to Supabase: %s", self.failed["institutional_setup"])
        
        return count
