"""Tests for labelling SyRB measures as general or by sector."""
import sys
import unittest
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from capital_overall import build_capital_overall_df
from etl import ETLPipeline, classify_syrb_exposure

RRE = "Residential Real Estate (RRE)"
CRE = "Commercial Real Estate (CRE)"
BOTH = "Real Estate (CRE & RRE)"


class ClassifyTests(unittest.TestCase):
    def test_labels(self):
        cases = [
            ("Domestic exposures", "New 1% sectoral SyRB. Applies only to CRE exposures", CRE),
            ("Domestic exposures", "A sectoral SyRB for retail exposures secured by residential property", RRE),
            ("Domestic exposures", "Extended to cover all real estate related\nactivities", BOTH),
            ("Domestic exposures", "A SRB of 4.5% is applied to all banks", "General"),
            ("All exposures", "Rate for one bank, given the current credit cycle", "General"),
            (None, "The SyRB is set by the credit coverage ratio of all institutions", "General"),
            (None, "SyRB of 7% for exposures to real estate companies, given current credit growth", CRE),
            (None, "A sectoral buffer for exposures to indebted non-financial companies", "Non-financial companies"),
            (None, "A sectoral buffer of 0.5% for all other exposures to natural persons", "Other exposures to natural persons"),
            (None, "De-activation of the sectoral buffer", "Other"),
            ("Retail exposures secured by residential property", "Reduced as credit demand and CRE risk fell", RRE),
            ("(b.i) residential property (b.ii) commercial immovable property (b.iii) other legal (b.iv) other natural",
             "A sectoral SyRB on domestic credit", "Credit exposures to residents"),
            (float("nan"), float("nan"), "General"),
        ]
        for scope, description, expected in cases:
            with self.subTest(description=description):
                self.assertEqual(classify_syrb_exposure(scope, description), expected)


class SourceFileTests(unittest.TestCase):
    def test_austria_and_malta(self):
        syrb = ETLPipeline(ROOT / "data", "", "")._process_syrb()

        def label(iso2, date):
            row = syrb[(syrb["iso2"] == iso2) & (syrb["date"] == date)].iloc[0]
            return row["exposure_type"], row["syrb_type"]

        self.assertEqual(label("AT", "2025-07-01"), (CRE, "Sectoral"))
        self.assertEqual(label("AT", "2025-01-01"), ("General", "General"))
        self.assertEqual(label("MT", "2023-03-28"), (RRE, "Sectoral"))

        stack = build_capital_overall_df(ccyb_df=None, syrb_df=syrb, osii_df=None).set_index("ISO2")
        self.assertEqual(stack.loc["AT", "SyRB"], 1.0)  # 0.5% to 1%, depending on the bank
        self.assertGreater(stack.loc["AT", "sSyRB"], 0)
        self.assertEqual(stack.loc["MT", ["SyRB", "sSyRB"]].tolist(), [0.0, 1.5])

    def test_levels_match_the_esrb_overview(self):
        etl = ETLPipeline(ROOT / "data", "", "")
        date, levels = etl._overview_syrb()
        syrb = etl._process_syrb()
        newer = set(syrb.loc[(syrb["date"] > date) & (syrb["date"] <= pd.Timestamp.now()), "iso2"])
        stack = build_capital_overall_df(ccyb_df=None, syrb_df=syrb, osii_df=None).set_index("ISO2")
        for iso2 in {country for country, _ in levels} - newer:
            expected = sorted(high for (country, _), (_, high) in levels.items() if country == iso2)
            found = sorted(rate for rate in stack.loc[iso2, ["SyRB", "sSyRB"]] if rate > 0)
            self.assertEqual(found, expected, iso2)
        self.assertEqual(set(stack.index) - newer, {country for country, _ in levels} - newer)

    def test_france_ended_and_hungary_started(self):
        syrb = ETLPipeline(ROOT / "data", "", "")._process_syrb()
        stack = build_capital_overall_df(ccyb_df=None, syrb_df=syrb, osii_df=None).set_index("ISO2")
        self.assertEqual(stack.loc["HU", "sSyRB"], 1.0)
        self.assertNotIn("FR", stack.index)  # no buffer in force, so nothing to stack
        before = syrb[(syrb["iso2"] == "FR") & (syrb["date"] == "2023-08-01")].iloc[0]
        self.assertEqual(before["rate_numeric"], 3.0)


if __name__ == "__main__":
    unittest.main()
