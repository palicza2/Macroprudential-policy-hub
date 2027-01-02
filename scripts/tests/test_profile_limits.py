"""Limits in the country profiles come from the expert tables, and O-SII ranges are exact."""
import sys
import unittest
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from bbm.gold import FAMILY_DTI, KIND_NEW, DeltaItem, GoldPaths, build_gold_list_html, load_dti_gold, load_ltv_gold, profile_limits
from country_profiles.data_aggregators import get_active_measures, get_current_status
from country_profiles.profile_mapper import osii_status_from_rates, rate_range


class LimitTests(unittest.TestCase):
    def test_every_rate_of_the_tables_reaches_the_profile(self):
        paths = GoldPaths.from_config()
        ltv, dti = load_ltv_gold(paths), load_dti_gold(paths)
        limits = profile_limits(ltv, dti)
        for table, key, columns in ((ltv, "LTV", ["Limit_FTB_OOO", "Limit_SSB_BTL", "Other_Limits"]),
                                    (dti, "DTI/LTI", ["Standard Limit", "Preferential Limit (FTB/Green/Age)"])):
            for _, row in table.iterrows():
                written = pd.Series([str(row[c]) for c in columns]).str.findall(r"\d[\d.]*").sum()
                shown = " ".join(line["label"] + " " + line["value"] for line in limits[row["Country"]][key]["lines"])
                self.assertTrue(written, row["Country"])
                for number in written:
                    self.assertIn(number, shown, row["Country"])

    def test_one_line_per_kind_of_borrower(self):
        table = pd.DataFrame([{"Country": "IE", "Legal_Form": "Recommendation", "Limit_FTB_OOO": None,
                               "Limit_SSB_BTL": "90% (SSB); 70% (BTL)", "Other_Limits": None}])
        limit = profile_limits(table, None)["IE"]["LTV"]
        self.assertEqual(limit["legal_form"], "Recommendation")
        self.assertEqual(limit["lines"], [{"label": "Second and subsequent buyers", "value": "90%"},
                                          {"label": "Buy-to-let", "value": "70%"}])

    def test_list_names_esrb_entries_without_a_table_row(self):
        item = DeltaItem(key="k", family=FAMILY_DTI, country="CZ", measure="DTI", kind=KIND_NEW, reason="",
                         description="Recommended limit of 7", current_hash="", approved_hash="", gold_row=None)
        html = build_gold_list_html(pd.DataFrame([{"Country": "IE", "Type": "LTI", "Standard Limit": "3.5x"}]), [item])
        self.assertIn("not in the table above", html)
        self.assertIn("CZ", html)


class OsiiRangeTests(unittest.TestCase):
    def test_ranges_are_not_rounded(self):
        self.assertEqual(rate_range(0.45, 1.75), "0.45-1.75%")
        self.assertEqual(rate_range(1, 2), "1-2%")
        self.assertEqual(rate_range(0.5, 0.5), "0.5%")
        self.assertEqual(osii_status_from_rates(None, [0.25, 2.25])["rate_display"], "0.25-2.25%")

    def test_both_places_on_the_page_show_the_same_range(self):
        banks = pd.DataFrame([{"country": "Austria", "iso2": "AT", "bank_name": n, "rate_numeric": r, "status": "Active"}
                              for n, r in (("A", 0.45), ("B", 1.75))])
        for block in (get_current_status, get_active_measures):
            self.assertEqual(block("Austria", {"osii_df": banks})["osii"]["rate_display"], "0.45-1.75%")


if __name__ == "__main__":
    unittest.main()
