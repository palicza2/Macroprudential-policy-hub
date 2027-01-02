"""Tests for database writes: tables are independent, failures are reported, every CCyB decision is kept."""
import json
import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

import httpx
import pandas as pd
from postgrest.exceptions import APIError

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from country_profiles.profile_mapper import profile_from_supabase_rows
from etl import ETLPipeline
from pipeline import orchestrator
from pipeline.manifest import PipelineManifest, SkipPlan
from pipeline.writers import supabase_writer
from pipeline.writers.supabase_writer import SupabaseWriter, short_error
from utils.dataframe import ccyb_schedule

NEW_KEY = "country_iso2,effective_date,decision_date"
OLD_KEY = "country_iso2,effective_date"


def api_error(message, code="22001"):
    return APIError({"message": message, "code": code, "hint": None, "details": None})


class FakeClient:
    """Accepts every write unless the table is in `errors`; `keys` are the unique constraints of ccyb_decisions."""

    def __init__(self, errors=None, keys=(NEW_KEY,)):
        self.errors, self.keys, self.rows = errors or {}, keys, {}

    def table(self, name):
        def write(records, on_conflict=None):
            query = MagicMock()
            query.execute.side_effect = lambda: self._store(name, records, on_conflict)
            return query
        table = MagicMock()
        table.insert.side_effect = table.upsert.side_effect = write
        return table

    def _store(self, name, records, on_conflict):
        if name in self.errors:
            raise self.errors[name]
        if name == "ccyb_decisions" and on_conflict not in self.keys:
            raise api_error("there is no unique or exclusion constraint matching the ON CONFLICT specification", "42P10")
        rows = records if isinstance(records, list) else [records]
        json.dumps(rows, allow_nan=False)
        self.rows.setdefault(name, []).extend(rows)
        return MagicMock(data=[{"id": i + 1} for i in range(len(rows))])


def writer_with(client):
    writer = SupabaseWriter(enabled=False)
    writer.enabled = writer.requested = True
    writer.client = client
    return writer


def ccyb_rows(*items):
    df = pd.DataFrame(items, columns=["iso2", "date", "decision_date", "rate", "status"])
    df["country"] = df["iso2"]
    for col in ("date", "decision_date"):
        df[col] = pd.to_datetime(df[col])
    return df


REVISED = ccyb_rows(
    ("BE", "2020-07-01", "2020-06-26", 0.0, "Confirmation"),
    ("BE", "2020-07-01", "2019-06-28", 0.5, "Increase"),
    ("BE", "2020-04-01", "2020-03-27", 0.0, "Decrease"),
)


ETL = ETLPipeline(ROOT / "data", "", "", "")


class SourceData(unittest.TestCase):
    """A few real rows of each source table: enough to go through the transformers, and quick."""

    @classmethod
    def setUpClass(cls):
        cls.tables = {
            "ccyb_df": REVISED, "syrb_df": ETL._process_syrb().head(3),
            "bbm_df": ETL._process_bbm().head(3), "osii_df": ETL._process_osii().head(3),
        }


class IndependentTableTests(SourceData):
    def test_one_failing_table_does_not_stop_the_others(self):
        tables = {"countries": None, "ccyb_decisions": "ccyb", "syrb_measures": "syrb",
                  "bbm_measures": "bbm", "osii_banks": "osii"}
        for failing in tables:
            with self.subTest(failing=failing):
                writer = writer_with(FakeClient({failing: api_error("value too long")}))
                results = writer.write_etl_data(**self.tables)
                self.assertEqual(writer.failed, {failing: "value too long"})
                self.assertEqual(set(writer.written), set(tables) - {failing})
                self.assertEqual({"ccyb", "syrb", "bbm", "osii"} <= set(results), failing == "countries")

    def test_dti_failure_keeps_ltv(self):
        writer = writer_with(FakeClient({"dti_lti_rules": api_error("too wide")}))
        with patch.object(supabase_writer, "transform_dti_lti_data", return_value=[{"country_iso2": "AT", "measure_code": "A"}]), \
                patch.object(supabase_writer, "transform_ltv_data", return_value=[{"country_iso2": "AT"}]):
            results = writer.write_bbm_structured_data(pd.DataFrame({"a": [1]}), pd.DataFrame({"a": [1]}))
        self.assertEqual(results, {"ltv": 1})
        self.assertEqual(writer.report()["failed"], {"dti_lti_rules": "too wide"})

    def test_database_offline_ends_quickly_and_is_reported(self):
        tables = ("countries", "ccyb_decisions", "syrb_measures", "bbm_measures", "osii_banks")
        client = FakeClient(dict.fromkeys(tables, httpx.ConnectTimeout("no answer")))
        calls, store = [], client._store
        client._store = lambda name, *a: calls.append(name) or store(name, *a)
        writer = writer_with(client)
        self.assertEqual(writer.write_etl_data(**self.tables), {})
        self.assertEqual(set(writer.failed), set(tables))
        self.assertEqual(len(calls), 1)

    def test_source_without_usable_rows_is_a_failure(self):
        writer = writer_with(FakeClient())
        with patch.object(supabase_writer, "transform_osii_data", return_value=[]):
            writer.write_etl_data(**self.tables)
        self.assertEqual(list(writer.failed), ["osii_banks"])

    def setup_with(self, error):
        client = MagicMock()
        client.table.return_value.upsert.return_value.execute.side_effect = [error, None, None]
        writer = writer_with(client)
        profiles = {c: {"iso2": c, "institutional_setup": {"ai_description": "x"}} for c in ("AT", "BE", "CZ")}
        return writer.write_institutional_setup(profiles), writer

    def test_one_rejected_setup_row_does_not_stop_the_others(self):
        count, writer = self.setup_with(api_error("bad row"))
        self.assertEqual(count, 2)
        self.assertEqual(writer.failed, {"institutional_setup": "1 rows failed, first AT: bad row"})

    def test_setup_stops_when_the_database_is_down(self):
        count, writer = self.setup_with(httpx.ConnectError("no connection"))
        self.assertEqual(count, 0)
        self.assertEqual(writer.client.table.call_count, 1)
        self.assertIn("no connection", writer.failed["institutional_setup"])


class RunReportTests(SourceData):
    def report_of(self, writer):
        runner = orchestrator.PipelineOrchestrator.__new__(orchestrator.PipelineOrchestrator)
        runner.supabase_writer = writer
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "run_report.json"
            with patch.object(orchestrator, "RUN_REPORT_PATH", path):
                runner.write_run_report()
            return json.loads(path.read_text(encoding="utf-8"))

    def test_content(self):
        writer = writer_with(FakeClient({"syrb_measures": api_error("value too long")}))
        writer.write_etl_data(**self.tables)
        report = self.report_of(writer)
        self.assertEqual(set(report), {"generated_at", "sources", "database"})
        pd.Timestamp(report["generated_at"])
        self.assertEqual(set(report["database"]), {"enabled", "written", "failed"})
        self.assertIs(report["database"]["enabled"], True)
        self.assertEqual(report["database"]["written"]["osii_banks"], len(self.tables["osii_df"]))
        self.assertEqual(report["database"]["failed"], {"syrb_measures": "value too long"})

    def test_disabled_writer_is_not_a_failure(self):
        self.assertEqual(self.report_of(SupabaseWriter(enabled=False))["database"],
                         {"enabled": False, "written": {}, "failed": {}})

    def test_writer_that_cannot_start_is_a_failure(self):
        config = patch.object(supabase_writer, "SupabaseConfig", side_effect=ValueError("SUPABASE_URL is required"))
        for start in (config, patch.object(supabase_writer, "SupabaseConfig", None)):
            with start:
                writer = SupabaseWriter(enabled=True)
            self.assertFalse(writer.is_enabled())
            database = self.report_of(writer)["database"]
            self.assertIs(database["enabled"], True)
            self.assertEqual(list(database["failed"]), ["connection"])

    def test_errors_hold_no_secrets(self):
        with patch.dict(os.environ, {"SUPABASE_SERVICE_KEY": "top-secret-value"}):
            text = short_error(ValueError(
                "top-secret-value at https://user:pw@db.example.co/x and postgresql://a:b@c/d\n"
                "with eyJhbGci.eyJyb2xl.sig and sb_secret_abc123 " + "x" * 500))
        for secret in ("top-secret", "pw@", "a:b", "eyJ", "abc123", "\n"):
            self.assertNotIn(secret, text)
        self.assertLessEqual(len(text), 200)


class CcybDecisionTests(unittest.TestCase):
    def written(self, df, **client):
        writer = writer_with(FakeClient(**client))
        writer.write_etl_data(ccyb_df=df)
        self.assertEqual(writer.failed, {})
        return writer.client.rows["ccyb_decisions"]

    def test_every_decision_is_kept(self):
        rows = self.written(REVISED)
        self.assertEqual(sorted(r["rate"] for r in rows if r["effective_date"] == "2020-07-01"), [0.0, 0.5])

    def test_latest_decision_wins_before_the_migration(self):
        rows = self.written(REVISED, keys=(OLD_KEY,))
        self.assertEqual({r["effective_date"]: r["rate"] for r in rows}, {"2020-07-01": 0.0, "2020-04-01": 0.0})
        self.assertNotIn("_decided", rows[0])

    def test_other_errors_do_not_use_the_old_key(self):
        writer = writer_with(FakeClient({"ccyb_decisions": api_error("value too long")}, keys=(OLD_KEY,)))
        writer.write_etl_data(ccyb_df=REVISED)
        self.assertEqual(writer.failed, {"ccyb_decisions": "value too long"})

    def test_duplicates_and_missing_decision_dates(self):
        undated = REVISED.assign(decision_date=REVISED["decision_date"].where(REVISED["rate"] > 0))
        rows = self.written(pd.concat([undated, undated], ignore_index=True))
        self.assertEqual(len(rows), 3)
        self.assertEqual(sum(r["decision_date"] is None for r in rows), 2)
        self.assertEqual(len(self.written(undated, keys=(OLD_KEY,))), 2)

    def test_database_rows_give_the_same_rates_as_the_chart(self):
        source = ETL._process_ccyb()
        expected = ccyb_schedule(source).groupby("iso2")
        rows = pd.DataFrame(self.written(source))
        self.assertFalse(rows.duplicated(NEW_KEY.split(",")).any())
        for iso2, group in expected:
            decisions = rows[rows["country_iso2"] == iso2].to_dict("records")
            history = profile_from_supabase_rows(iso2, iso2, ccyb_decisions=decisions)["historical_evolution"]["ccyb"]
            self.assertEqual([(h["date"], h["rate"]) for h in history],
                             [(f"{d:%Y-%m-%d}", r) for d, r in zip(group["date"], group["rate"])], iso2)
            json.dumps(history, allow_nan=False)


class ManifestTests(unittest.TestCase):
    def test_changed_writer_code_writes_the_tables_again(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            code = root / "pipeline" / "writers" / "supabase_writer.py"
            code.parent.mkdir(parents=True)
            code.write_text("v1", encoding="utf-8")
            manifest = PipelineManifest(root, root, root, root)
            manifest.write(plan=SkipPlan(), news_fetched=False, supabase_wrote=True)
            self.assertTrue(manifest.refine_after_silver(SkipPlan()).supabase)
            code.write_text("v2", encoding="utf-8")
            self.assertFalse(manifest.refine_after_silver(SkipPlan()).supabase)
            manifest.write(plan=SkipPlan(), news_fetched=False, supabase_wrote=False)
            self.assertFalse(manifest.refine_after_silver(SkipPlan()).supabase)


if __name__ == "__main__":
    unittest.main()
