"""Tests for the in-force rule, O-SII country rows and Supabase row replacement."""
import sys
import unittest
from pathlib import Path
from unittest.mock import MagicMock

import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from capital_overall import build_capital_overall_df
from country_profiles.data_aggregators import get_active_measures, get_current_status
from etl import ETLPipeline
from pipeline.writers.supabase_writer import SupabaseWriter
from utils.dataframe import is_in_force


def syrb_rows():
    return pd.DataFrame({
        "country": ["Austria"] * 3,
        "iso2": ["AT"] * 3,
        "syrb_type": ["General"] * 3,
        "exposure_type": ["General"] * 3,
        "rate_numeric": [1.0, 2.0, 3.0],
        "date": pd.to_datetime(["2025-07-01", "2019-01-01", "2018-01-01"]),
        "status": ["Is currently applicable", "Not active", "Revoked"],
    })


class InForceTests(unittest.TestCase):
    def test_status_wording(self):
        cases = {
            "Active": True, "Is currently applicable": True, "Not active": False,
            "Inactive": False, "Revoked": False, "Deactivated": False,
            "No longer applicable": False, None: False,
        }
        self.assertEqual(is_in_force(pd.Series(list(cases))).tolist(), list(cases.values()))

    def test_capital_stack_ignores_ended_measures(self):
        out = build_capital_overall_df(ccyb_df=None, syrb_df=syrb_rows(), osii_df=None)
        self.assertEqual(out.loc[0, "SyRB"], 1.0)
        self.assertEqual(out.loc[0, "TOTAL"], 3.5)

    def test_country_profile_uses_current_measure(self):
        data = {"syrb_df": syrb_rows()}
        self.assertEqual(get_current_status("Austria", data)["syrb"]["rate"], 1.0)
        self.assertEqual([m["rate"] for m in get_active_measures("Austria", data)["syrb"]], [1.0])


class SourceFileTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.etl = ETLPipeline(ROOT / "data", "", "")

    def test_osii_rows_have_real_countries(self):
        osii = self.etl._process_osii()
        self.assertTrue(osii["iso2"].astype(str).str.fullmatch(r"[A-Z]{2}").all())
        self.assertIn("DNB ASA", osii.loc[osii["country"] == "Norway", "bank_name"].tolist())

    def test_bbm_not_active_is_inactive(self):
        bbm = self.etl._process_bbm()
        ended = bbm["status"].astype(str).str.contains("not active", case=False)
        self.assertEqual(set(bbm.loc[ended, "active_status"]), {"Inactive"})


class ReplaceRowsTests(unittest.TestCase):
    def setUp(self):
        self.writer = SupabaseWriter(enabled=False)
        self.writer.client = MagicMock()
        self.table = self.writer.client.table.return_value

    def test_old_rows_removed_after_insert(self):
        self.table.insert.return_value.execute.return_value.data = [{"id": 12}, {"id": 11}]
        self.assertEqual(self.writer._replace_rows("osii_banks", [{}, {}]), 2)
        self.table.delete.return_value.lt.assert_called_once_with("id", 11)

    def test_old_rows_kept_when_insert_is_incomplete(self):
        self.table.insert.return_value.execute.return_value.data = [{"id": 11}]
        with self.assertRaises(RuntimeError):
            self.writer._replace_rows("osii_banks", [{}, {}])
        self.table.delete.assert_not_called()


if __name__ == "__main__":
    unittest.main()
