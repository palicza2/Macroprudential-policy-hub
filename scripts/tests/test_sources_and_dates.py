"""Dates of the source files and credit gaps, rows that left the source, peers and table headers."""
import sys
import unittest
from datetime import date
from pathlib import Path
from unittest.mock import MagicMock, patch

import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from ccyb import ccyb_gap_note
from country_profiles.data_aggregators import get_comparison
from esrb_status import as_of_date
from etl import ETLPipeline
from glossary import GLOSSARY, link_headers
from pipeline.quality_gate import QualityGateError, check_sources
from pipeline.writers.supabase_writer import SupabaseWriter
from render import source_dates_note
from utils.dataframe import ccyb_in_force
from utils.download import download_file_safely, workbook_saved_on

TODAY = date(2027, 1, 4)


class SourceFileTests(unittest.TestCase):
    def check(self, now, before, days=21):
        return check_sources({"ccyb": now}, {"ccyb": before}, days, TODAY)["ccyb"]

    def test_failed_download_reports_false_and_keeps_the_file(self):
        path = ROOT / "data" / "esrb.ccybd_CCyB_data.xlsx"
        before = path.read_bytes()
        with patch("utils.download.requests.get", side_effect=OSError("offline")):
            self.assertFalse(download_file_safely("https://example.invalid", path))
        self.assertEqual(path.read_bytes(), before)
        self.assertRegex(workbook_saved_on(path), r"^\d{4}-\d\d-\d\d$")

    def test_one_failed_download_is_tolerated_and_dated(self):
        before = {"saved_on": "2026-12-01", "fetched_on": "2026-12-28"}
        self.assertEqual(self.check({"saved_on": "2026-12-01", "downloaded": False}, before), before)
        self.assertEqual(self.check({"saved_on": "2026-12-20", "downloaded": True}, before)["fetched_on"], "2027-01-04")

    def test_old_missing_or_long_unfetched_copy_stops_the_build(self):
        before = {"saved_on": "2026-12-01", "fetched_on": "2026-12-28"}
        for now, prev in (
            ({"saved_on": "2026-08-04", "downloaded": False}, before),
            ({"saved_on": None, "downloaded": False}, before),
            ({"saved_on": "2026-12-01", "downloaded": False}, {**before, "fetched_on": "2026-12-01"}),
        ):
            with self.subTest(now=now), self.assertRaises(QualityGateError):
                self.check(now, prev)

    def test_page_names_dates_and_late_files(self):
        note = source_dates_note({"ccyb": {"saved_on": "2026-08-04", "fetched_on": "2026-12-28"},
                                  "capital": {"saved_on": "2026-07-15", "fetched_on": "2027-01-04"}})
        self.assertIn("CCyB data 4 August 2026", note)
        self.assertIn("Not updated in this build: CCyB data (last fetched 28 December 2026)", note)
        self.assertEqual(source_dates_note({}), "")


class DateTests(unittest.TestCase):
    def test_osii_date_is_the_date_of_the_overview(self):
        self.assertEqual(as_of_date(["x", None, "Combined buffer requirements as of 30 June 2026"]), pd.Timestamp("2026-06-30"))
        self.assertIsNone(as_of_date(["no date"]))
        dates = ETLPipeline(ROOT / "data", "", "", "")._process_osii()["date"]
        self.assertEqual(dates.nunique(), 1)
        self.assertLess(dates.iloc[0], pd.Timestamp.now().normalize())

    def test_gap_and_its_date_come_from_the_same_row(self):
        rows = pd.DataFrame({
            "country": "Bulgaria", "iso2": "BG", "rate": [2.0, 2.25], "status": "Increase",
            "decision_date": pd.to_datetime(["2022-09-29", "2026-03-31"]), "date": pd.to_datetime(["2023-10-01", "2027-04-01"]),
            "credit_gap": [-32.0, -16.86], "credit_gap_date": pd.to_datetime(["2022-06-30", "2025-12-31"]),
        })
        now = ccyb_in_force(rows, TODAY).iloc[0]
        self.assertEqual((now["rate"], now["credit_gap"], now["credit_gap_date"]), (2.0, -16.86, pd.Timestamp("2025-12-31")))

    def test_old_gaps_are_named(self):
        df = pd.DataFrame({"country": ["Liechtenstein", "Poland"], "iso2": ["LI", "PL"], "rate": [0.0, 2.0], "status": "x",
                           "decision_date": pd.to_datetime(["2019-06-01", "2025-09-25"]), "date": pd.to_datetime(["2019-07-01", "2026-09-30"]),
                           "credit_gap": [-7.9, 19.6], "credit_gap_date": pd.to_datetime(["2018-12-31", "2025-03-31"])})
        note = ccyb_gap_note(df, TODAY)
        self.assertIn("from December 2018 to March 2025", note)
        self.assertIn("1 of 2 are more than two years old (grey in the chart); the oldest is that of Liechtenstein.", note)


class TableDouble:
    """Just enough of the client to follow which ids are deleted."""

    def __init__(self, rows):
        self.rows, self.deleted = rows, []

    def table(self, name):
        query = MagicMock()
        query.upsert.side_effect = lambda records, **kw: MagicMock(**{"execute.return_value.data": records})
        query.select.return_value.order.return_value.range.side_effect = \
            lambda a, b: MagicMock(**{"execute.return_value.data": self.rows[a:b + 1]})
        query.delete.return_value.in_.side_effect = lambda column, ids: self.deleted.extend(ids) or MagicMock()
        return query


class StaleRowTests(unittest.TestCase):
    KEY = ["country_iso2", "decision_date"]

    def sync(self, rows, records):
        writer = SupabaseWriter(enabled=False)
        writer.client = TableDouble(rows)
        writer._sync("t", records, self.KEY)
        return writer.client.deleted

    def test_only_rows_that_left_the_source_are_deleted(self):
        rows = [{"id": 1, "country_iso2": "AT", "decision_date": "2020-01-01"}, {"id": 2, "country_iso2": "AT", "decision_date": None},
                {"id": 3, "country_iso2": "LI", "decision_date": "2020-01-01"}]
        source = [{"country_iso2": "AT", "decision_date": "2020-01-01"}, {"country_iso2": "AT", "decision_date": None}]
        self.assertEqual(self.sync(rows, source), [3])

    def test_tables_of_more_than_one_page(self):
        rows = [{"id": i, "country_iso2": "AT", "decision_date": str(i)} for i in range(2100)]
        self.assertEqual(self.sync(rows, [{k: r[k] for k in self.KEY} for r in rows[:-1]]), [2099])

    def test_empty_source_deletes_nothing(self):
        self.assertEqual(self.sync([{"id": 1, "country_iso2": "AT", "decision_date": None}], []), [])


class PageTests(unittest.TestCase):
    def test_peers_are_the_nearest_countries(self):
        names = pd.DataFrame({"iso2": ["AT", "BE", "CZ", "DE"], "country": ["Austria", "Belgium", "Czech Republic", "Germany"]})
        totals = pd.DataFrame({"ISO2": ["AT", "BE", "CZ", "DE"], "TOTAL": [5.0, 5.5, 5.1, 9.0]})
        found = get_comparison("Austria", {"capital_overall_df": totals, "ccyb_df": names})
        self.assertEqual([c["country"] for c in found["similar_countries"]], ["Czech Republic", "Belgium"])
        self.assertEqual(get_comparison("Norway", {"capital_overall_df": totals, "ccyb_df": names})["similar_countries"], [])

    def test_headers_link_to_the_glossary(self):
        linked = link_headers("<th>GSII/O-SII</th><th>sSyRB (not in the total)</th><th>Country</th><td>LTV</td>")
        self.assertEqual(linked.count("<a "), 2)
        self.assertIn("Global systemically", linked)
        self.assertIn("one kind of exposure", linked)
        self.assertNotIn("does not cover. The general", linked.split("sSyRB")[0])
        self.assertEqual(len({t for t, _, _ in GLOSSARY}), len(GLOSSARY))


if __name__ == "__main__":
    unittest.main()
