"""The capital total leaves out sectoral buffers, and missing data is not shown as zero."""
import sys
import unittest
from pathlib import Path
from unittest.mock import MagicMock

import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from capital_overall import build_capital_overall_df, capital_note, totals_above_any_bank
from country_profiles.profile_mapper import empty_profile, merge_all_profiles
from etl import ETLPipeline
from osii import build_all_sii_institutions_table_html, build_osii_table_html, prepare_osii_by_country
from render import render_capital_overall_table


def overview(*banks):
    """The ESRB overview sheet with one country; each bank is (O-SII, SyRB, combined requirement)."""
    rows = [[None] * 10 for _ in range(5)] + [["Romania"] + [None] * 9]
    rows += [[None, f"Bank number {i}", f"LEI{i}", 0.025, 0.01, None, osii, syrb, None, total]
             for i, (osii, syrb, total) in enumerate(banks)]
    book = MagicMock()
    book.parse.return_value = pd.DataFrame(rows, dtype=object)
    return ETLPipeline(ROOT / "data", "", "")._parse_capital_overview_sheet(book, "Overview of measures")


def syrb(rate, kind):
    return pd.DataFrame([{"iso2": "RO", "country": "Romania", "date": "2024-01-01", "rate_numeric": rate,
                          "syrb_type": kind, "exposure_type": kind, "status": "Is currently applicable"}])


class CapitalTotalTests(unittest.TestCase):
    def setUp(self):
        # The bank with the highest O-SII rate has no SyRB
        self.banks = overview((0.025, None, 0.06), (0.005, 0.02, 0.06), (None, 0.02, 0.055))

    def test_sectoral_buffer_is_beside_the_total(self):
        row = build_capital_overall_df(ccyb_df=None, syrb_df=syrb(7.0, "Sectoral"), osii_df=self.banks).loc[0]
        self.assertEqual((row["sSyRB"], row["TOTAL"]), (7.0, 5.0))

    def test_page_says_it_is_not_in_the_total(self):
        stack = build_capital_overall_df(ccyb_df=None, syrb_df=syrb(7.0, "Sectoral"), osii_df=self.banks)
        self.assertIn("<th>TOTAL</th><th>sSyRB (not in the total)</th>", render_capital_overall_table(stack))

    def test_highest_rates_of_different_banks_are_pointed_out(self):
        ccyb = pd.DataFrame([{"iso2": "RO", "country": "Romania", "rate": 1.0, "date": "2023-10-23", "decision_date": "2022-10-01"}])
        stack = build_capital_overall_df(ccyb_df=ccyb, syrb_df=syrb(2.0, "General"), osii_df=self.banks)
        self.assertEqual(stack.loc[0, "TOTAL"], 8.0)
        self.assertEqual(totals_above_any_bank(stack, self.banks), {"RO": 6.0})
        self.assertIn("Romania (6%)", capital_note(stack, self.banks))

    def test_a_ccyb_raised_after_the_overview_is_no_difference(self):
        ccyb = pd.DataFrame([{"iso2": "RO", "country": "Romania", "rate": 2.0, "date": "2026-10-23", "decision_date": "2025-10-01"}])
        banks = overview((0.025, None, 0.06))
        self.assertEqual(totals_above_any_bank(build_capital_overall_df(ccyb_df=ccyb, syrb_df=None, osii_df=banks), banks), {})

    def test_older_bank_table_gives_no_note(self):
        banks = self.banks.drop(columns=["combined_rate", "bank_ccyb"])
        self.assertEqual(totals_above_any_bank(build_capital_overall_df(ccyb_df=None, syrb_df=None, osii_df=banks), banks), {})


class MissingDataTests(unittest.TestCase):
    def test_bank_without_a_rate_is_not_an_osii(self):
        banks = overview((0.025, None, 0.06), (None, 0.02, 0.055))
        self.assertEqual(banks["status"].tolist(), ["Active", "No SII buffer"])
        self.assertEqual(banks["buffer_type"].notna().tolist(), [True, False])
        self.assertLessEqual(banks["status"].str.len().max(), 20)  # column width in the database
        for html in (build_osii_table_html(prepare_osii_by_country(banks), "Romania"), build_all_sii_institutions_table_html(banks)):
            self.assertNotIn("nan", html)
            self.assertEqual(html.count('<td class="buffer-type">O-SII</td>'), 1)

    def test_one_entry_per_country(self):
        merged = merge_all_profiles(
            {"Czech Republic": {**empty_profile("Czech Republic", "CZ"), "ai_analysis": "text"}},
            {"Czechia": {**empty_profile("Czechia", "CZ"), "recent_changes": [{"type": "CCyB"}]}, "Malta": empty_profile("Malta", "MT")},
        )
        self.assertEqual(sorted(merged), ["Czech Republic", "Malta"])
        self.assertEqual(merged["Czech Republic"]["country"], "Czech Republic")
        self.assertEqual(merged["Czech Republic"]["ai_analysis"], "text")
        self.assertEqual(len(merged["Czech Republic"]["recent_changes"]), 1)


if __name__ == "__main__":
    unittest.main()
