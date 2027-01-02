"""Tests for what the AI texts are based on and when they are refreshed."""
import sys
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

import llm_runner
from llm.number_guard import NumberGuard
from llm_analysis import bbm_type_facts, df_to_string, capital_facts, month_end_facts
from llm_tasks import LLMTask, build_chart_tasks
from pipeline.serializers.llm_formatter import denies_active_syrb, format_profile_for_llm, has_profile_data
from syrb import syrb_in_force

HUNGARY = {"syrb": {"rate": 0.0, "ssyrb": [{"exposure": "Real Estate (CRE & RRE)", "rate": 1.0, "date": "2026-01-01T00:00:00"}]}}


class ProfileInputTests(unittest.TestCase):
    def test_sectoral_buffer_is_listed(self):
        text = format_profile_for_llm({"country": "Hungary", "current_status": HUNGARY})
        self.assertIn("General SyRB: none", text)
        self.assertIn("Sectoral SyRB on Real Estate (CRE & RRE): 1%, already in force", text)

    def test_rates_and_names_are_readable(self):
        text = format_profile_for_llm({"country": "Austria", "current_status": {
            "ccyb": {"rate": 0.0}, "osii": {"rate": 1.7500000000000002}, "bbm": ["LTV", "Stress T."]}})
        self.assertIn("Countercyclical Capital Buffer (CCyB): 0%", text)
        self.assertIn("highest rate: 1.75%", text)
        self.assertIn("LTV, stress test", text)

    def test_no_buffer_is_stated(self):
        text = format_profile_for_llm({"country": "France", "current_status": {"ccyb": {"rate": 1.0}, "syrb": None}})
        self.assertIn("Sectoral SyRB: none", text)

    def test_missing_capital_data_is_not_called_zero(self):
        text = format_profile_for_llm({"country": "United Kingdom", "current_status": {"bbm": ["LTI"]}})
        self.assertIn("NO DATA", text)
        self.assertNotIn("SyRB: none", text)
        self.assertIn("do not say who decides", text)

    def test_empty_profile_is_not_described(self):
        self.assertFalse(has_profile_data({"current_status": {"ccyb": None, "bbm": []}, "recent_changes": []}))
        self.assertTrue(has_profile_data({"current_status": HUNGARY}))

    def test_denial_is_detected(self):
        for text in (
            "The absence of a Systemic Risk Buffer (SyRB) at 0.0% implies no need.",
            "There are no active cyclical capital buffers (CCyB) or systemic risk buffers (SyRB) in place.",
        ):
            self.assertTrue(denies_active_syrb(text, HUNGARY), text)
            self.assertFalse(denies_active_syrb(text, {"syrb": None}), text)
        for text in (
            "There is no general SyRB, but a sectoral SyRB of 1% applies to real estate.",
            "No CCyB applies. The SyRB is 1%.",
        ):
            self.assertFalse(denies_active_syrb(text, HUNGARY), text)


class ManifestTests(unittest.TestCase):
    def test_files_behind_the_texts_trigger_a_refresh(self):
        from pipeline.manifest import LLM_RELATIVE, VIZ_RELATIVE
        for path in ("llm_runner.py", "pipeline/serializers/llm_formatter.py", "pipeline/stages/profile_stage.py"):
            self.assertIn(path, LLM_RELATIVE)
        self.assertIn("syrb.py", VIZ_RELATIVE)
        for path in LLM_RELATIVE + VIZ_RELATIVE:
            self.assertTrue((ROOT / path).exists(), path)


class ChartCommentTests(unittest.TestCase):
    def test_every_chart_task_has_data(self):
        names = build_chart_tasks.__kwdefaults__ or {}
        args = [a for a in build_chart_tasks.__annotations__ if a != "return"]
        tasks = build_chart_tasks(**{a: "table" for a in set(args) | set(names)})
        self.assertEqual([t.id for t in tasks if t.img and not t.data], [])

    def test_image_without_data_is_not_cached(self):
        analyzer = MagicMock(config={"model_name": "m"}, guard=NumberGuard())
        analyzer._clean_text.side_effect = lambda text, is_global: text
        with patch.object(llm_runner, "_cache") as cache, patch.object(llm_runner, "StrOutputParser") as parser:
            cache.get.return_value = "old"
            chain = analyzer._get_llm.return_value.__or__.return_value
            chain.invoke.return_value = "new"
            tasks = [LLMTask(id="a", prompt="p", img="chart"), LLMTask(id="b", prompt="p", img="chart", data="t")]
            self.assertEqual(llm_runner.run_tasks(analyzer=analyzer, tasks=tasks, plot_paths={}), {"a": "new", "b": "old"})
            cache.set.assert_not_called()

    def test_month_end_facts(self):
        dates = pd.date_range("2026-01-01", "2026-04-10")
        df = pd.DataFrame({"date": dates, "n": [28 if d < pd.Timestamp("2026-03-15") else 27 for d in dates]})
        facts = month_end_facts(df, months=3)
        self.assertIn("28 countries at the end of 2026-01, 27 on 2026-04-10 (fell)", facts)
        self.assertIn("changed: 2026-03 from 28 to 27.", facts)

    def test_finished_month_is_called_its_end(self):
        df = pd.DataFrame({"date": pd.date_range("2026-01-01", "2026-04-30"), "n": 5})
        self.assertIn("5 countries at the end of 2026-02, 5 at the end of 2026-04", month_end_facts(df, months=3))

    def test_sectoral_buffer_is_named_outside_the_total(self):
        df = pd.DataFrame([{"ISO2": "DK", "CCoB": 2.5, "CCyB": 2.5, "GSII/O-SII": 3.0, "SyRB": 0.0, "sSyRB": 7.0, "TOTAL": 8.0}])
        self.assertTrue(capital_facts(df).endswith("GSII/O-SII 3%; not in the total: sSyRB 7% on some exposures"))

    def test_no_table_is_cut(self):
        self.assertIn("country 199", df_to_string(pd.DataFrame({"country": [f"country {i}" for i in range(200)]})))

    def test_borrower_measures_of_every_country_are_counted(self):
        rows = [{"country": f"Country {i:03}", "measure_type": "Loan-to-value (LTV)"} for i in range(120)]
        facts = bbm_type_facts(pd.DataFrame(rows * 2 + [{"country": "Country 000", "measure_type": "DTI"}]))
        self.assertIn("Loan-to-value (LTV): 120 countries: Country 000", facts)
        self.assertIn("Debt-to-income (DTI): 1 country: Country 000", facts)
        self.assertIn("Country 000: 2 types: Debt-to-income (DTI), Loan-to-value (LTV)", facts)
        self.assertIn("Country 119", facts)

    def test_capital_total_lists_every_part(self):
        df = pd.DataFrame([{"ISO2": "LU", "CCoB": 2.5, "CCyB": 0.5, "GSII/O-SII": 1.0, "SyRB": 0.0, "sSyRB": 0.0, "TOTAL": 4.0}])
        self.assertEqual(capital_facts(df), "LU: TOTAL 4% = CCoB 2.5% + CCyB 0.5% + GSII/O-SII 1%")

    def test_older_buffer_in_force_is_kept(self):
        df = pd.DataFrame({
            "iso2": ["BE", "BE"], "exposure_type": ["RRE", "RRE"], "rate_numeric": [6.0, 0.0],
            "date": pd.to_datetime(["2024-04-01", "2026-07-01"]),
            "status": ["Is currently applicable", "Not active"],
        })
        self.assertEqual(syrb_in_force(df)["rate_numeric"].tolist(), [6.0])


if __name__ == "__main__":
    unittest.main()
