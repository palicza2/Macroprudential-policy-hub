"""Sectors and types of measures are grouped in code, not guessed from texts or left to the model."""
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from bbm.dti_lti.items_builder import build_dti_lti_items
from llm_analysis import LLMAnalyzer, syrb_sector_facts
from syrb import syrb_in_force


class DtiLtiItemTests(unittest.TestCase):
    def test_only_the_esrb_type_counts(self):
        rows = [("LI", "Loan amortisation", "Affordability defined as a loan-service-to-income ratio below 33%"),
                ("IE", "Loan-to-value (LTV)", "LTV limit raised. Allowances for the LTI limit apply per borrower type"),
                ("IE", "Loan-to-income (LTI)", "LTI limit of 4 times income"),
                ("CZ", "DTI", "DTI ratio of at most 7")]
        frame = pd.DataFrame(rows, columns=["iso2", "measure_type", "description"]).assign(
            country="x", active_status="Active", status="Is currently applicable")
        items = [(i["iso2"], i["measure_short"], i["description"][:3]) for i in build_dti_lti_items(frame)]
        self.assertEqual(sorted(items), [("CZ", "DTI", "DTI"), ("IE", "LTI", "LTI")])


class SectorTests(unittest.TestCase):
    def test_each_country_is_under_its_own_sector(self):
        frame = pd.DataFrame([
            ("Austria", "Commercial Real Estate (CRE)", 2.0, 2.0), ("Austria", "General", 1.0, 0.5),
            ("Malta", "Real Estate (CRE & RRE)", 1.5, 1.5), ("Denmark", "Commercial Real Estate (CRE)", 7.0, 7.0),
            ("Belgium", "Residential Real Estate (RRE)", 0.0, 0.0),
        ], columns=["country", "exposure_type", "rate_numeric", "rate_min"])
        self.assertEqual(syrb_sector_facts(frame).splitlines(), [
            "All exposures (general buffer): 1 country: Austria 0.5-1%",
            "Commercial real estate only: 2 countries: Denmark 7%, Austria 2%",
            "Both commercial and residential real estate: 1 country: Malta 1.5%",
        ])

    def test_the_build_gives_the_model_the_groups(self):
        syrb = pd.read_parquet(ROOT / "data" / "processed_syrb.parquet")
        seen = {}

        def record(*, analyzer, tasks, plot_paths):
            seen.update({task.id: task.data for task in tasks})
            return {}

        with patch("llm_analysis.run_tasks", record), patch("llm_analysis.run_task", return_value=""):
            LLMAnalyzer({"model_name": "none"}).run_analysis({"syrb_in_force_df": syrb_in_force(syrb)}, {}, {})
        self.assertIn("All exposures (general buffer): ", seen["syrb_sectoral_analysis"])


if __name__ == "__main__":
    unittest.main()
