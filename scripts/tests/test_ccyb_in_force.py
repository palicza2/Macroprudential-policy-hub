"""Tests for which CCyB rate applies today and what the AI texts are told about changes."""
import sys
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

import llm_runner
from llm.number_guard import NumberGuard
from capital_overall import build_capital_overall_df
from ccyb import ccyb_announced_note, ccyb_changes_text, ccyb_gap_groups, ccyb_level_groups
from country_profiles.data_aggregators import get_current_status, get_recent_changes
from country_profiles.profile_mapper import profile_from_supabase_rows
from llm_analysis import osii_by_country_table
from llm_tasks import NO_DATA, LLMTask, build_chart_tasks, build_osii_analysis_task
from news import news_facts
from pipeline.serializers.llm_formatter import format_profile_for_llm
from syrb import syrb_changes_text
from utils.dataframe import ccyb_announced, ccyb_change_only_points, ccyb_in_force

TODAY = "2026-12-27"


def rows(country, iso2, *items):
    cols = ["date", "decision_date", "rate", "status", "credit_gap"]
    return [{"country": country, "iso2": iso2, **dict(zip(cols, item))} for item in items]


CCYB = pd.DataFrame(
    rows("Croatia", "HR",
         ("2027-10-01", "2026-09-30", 2.25, "Increase", 5.0),
         ("2027-01-01", "2025-12-05", 2.0, "Increase", 4.0),
         ("2024-06-30", "2023-06-30", 1.5, "Increase", 1.0))
    + rows("Germany", "DE",
           ("2023-02-01", "2022-01-31", 0.75, "Increase", 1.0),
           ("2023-02-01", "2026-11-15", 0.75, "Confirmation", 3.0),
           ("2020-07-01", "2019-06-28", 0.25, "Increase", 1.0),
           ("2020-04-01", "2020-03-31", 0.0, "Decrease", 1.0))
    + rows("Poland", "PL",
           ("2026-09-30", "2025-09-25", 2.0, "Increase", 1.0),
           ("2025-09-25", "2024-09-24", 1.0, "First time setting", 1.0))
)
for col in ("date", "decision_date"):
    CCYB[col] = pd.to_datetime(CCYB[col])


class ScheduleTests(unittest.TestCase):
    def test_announced_rate_is_not_in_force(self):
        now = ccyb_in_force(CCYB, TODAY).set_index("iso2")
        self.assertEqual(now.loc["HR", "rate"], 1.5)
        self.assertEqual(ccyb_announced(CCYB, TODAY)["rate"].tolist(), [2.0, 2.25])

    def test_rate_applies_from_its_start_date(self):
        self.assertEqual(ccyb_in_force(CCYB, "2026-12-31").set_index("iso2").loc["HR", "rate"], 1.5)
        self.assertEqual(ccyb_in_force(CCYB, "2027-01-01").set_index("iso2").loc["HR", "rate"], 2.0)

    def test_cancelled_increase_never_applies(self):
        self.assertEqual(ccyb_in_force(CCYB, "2020-12-31").set_index("iso2").loc["DE", "rate"], 0.0)
        points = ccyb_change_only_points(CCYB[CCYB["iso2"] == "DE"])
        self.assertEqual(points["rate"].tolist(), [0.0, 0.75])

    def test_credit_gap_comes_from_newest_decision(self):
        now = ccyb_in_force(CCYB, TODAY).set_index("iso2")
        self.assertEqual(now.loc["DE", "credit_gap"], 3.0)
        self.assertEqual(now.loc["DE", "date"], pd.Timestamp("2023-02-01"))

    def test_confirmation_can_stand_in_for_the_original_decision(self):
        df = CCYB[(CCYB["iso2"] == "HR")].copy()
        df.loc[df["rate"] == 1.5, ["status", "decision_date"]] = ["Confirmation", pd.Timestamp("2026-12-01")]
        self.assertEqual(ccyb_in_force(df, TODAY)["rate"].tolist(), [1.5])
        self.assertEqual(ccyb_announced(df, TODAY)["rate"].tolist(), [2.0, 2.25])

    def test_empty_input(self):
        for df in (None, pd.DataFrame()):
            self.assertTrue(ccyb_in_force(df).empty)
            self.assertTrue(ccyb_announced(df).empty)
            self.assertEqual(ccyb_announced_note(df), "")


class UseTests(unittest.TestCase):
    """Dates are relative to the day the test runs, because this code uses today's date."""

    def setUp(self):
        now = pd.Timestamp.now().normalize()
        self.start = now + pd.Timedelta(days=90)
        self.recent = now - pd.Timedelta(days=30)
        self.df = pd.DataFrame(rows(
            "Croatia", "HR",
            (now - pd.Timedelta(days=900), now - pd.Timedelta(days=1200), 1.0, "Increase", 1.0),
            (self.recent, now - pd.Timedelta(days=400), 1.5, "Increase", 1.0),
            (self.start, now - pd.Timedelta(days=60), 2.25, "Increase", 1.0),
        ))

    def test_capital_stack_uses_rate_in_force(self):
        out = build_capital_overall_df(ccyb_df=self.df, syrb_df=None, osii_df=None)
        self.assertEqual(out.loc[0, "CCyB"], 1.5)
        self.assertEqual(out.loc[0, "TOTAL"], 4.0)

    def test_profile_separates_announced_rate(self):
        status = get_current_status("Croatia", {"ccyb_df": self.df})
        self.assertEqual(status["ccyb"]["rate"], 1.5)
        self.assertEqual(status["ccyb"]["announced"], [{"rate": 2.25, "date": f"{self.start:%Y-%m-%d}"}])
        text = format_profile_for_llm({"country": "Croatia", "current_status": status})
        self.assertIn("(CCyB): 1.5%", text)
        self.assertIn(f"NOT in force yet:\n- CCyB of 2.25% from {self.start:%Y-%m-%d}", text)

    def test_database_profile_uses_the_same_rule(self):
        decisions = [
            {"effective_date": f"{r.date:%Y-%m-%d}", "decision_date": f"{r.decision_date:%Y-%m-%d}",
             "rate": r.rate, "status": r.status, "credit_gap": r.credit_gap}
            for r in self.df.itertuples()
        ]
        ccyb = profile_from_supabase_rows("Croatia", "HR", ccyb_decisions=decisions)["current_status"]["ccyb"]
        self.assertEqual(ccyb["rate"], 1.5)
        self.assertEqual(ccyb["announced"], [{"rate": 2.25, "date": f"{self.start:%Y-%m-%d}"}])
        self.assertIsNone(profile_from_supabase_rows("Nowhere", "XX")["current_status"]["ccyb"])

    def test_recent_changes_hold_the_first_but_not_the_future_one(self):
        changes = get_recent_changes("Croatia", {"ccyb_df": self.df})
        self.assertEqual([c["change"] for c in changes], ["1.00% → 1.50%"])


class TextInputTests(unittest.TestCase):
    def test_only_real_changes_are_listed(self):
        text = ccyb_changes_text(CCYB, TODAY)
        self.assertIn("(1 of 3 countries): Poland from 1% to 2% on 2026-09-30.", text)
        self.assertIn("decreases that took effect in the last 12 months (0 of 3 countries): none.", text)
        self.assertNotIn("Germany", text)
        self.assertIn("do NOT apply yet: Croatia 2% from 2027-01-01; Croatia 2.25% from 2027-10-01.", text)

    def test_old_and_ended_buffers_are_not_new(self):
        text = syrb_changes_text(pd.DataFrame({
            "country": ["Denmark", "Hungary", "Finland"], "exposure_type": ["CRE", "RRE", "General"],
            "rate_numeric": [7.0, 1.0, 1.0], "date": pd.to_datetime(["2024-06-30", "2026-01-01", "2026-07-01"]),
            "status": ["Is currently applicable", "Is currently applicable", "Not active"]}), TODAY)
        self.assertNotIn("Denmark", text)
        self.assertIn("Hungary, RRE buffer of 1%: applies from 2026-01-01", text)
        self.assertIn("Finland, General buffer of 1%: listed as no longer in force, start date 2026-07-01", text)

    def test_countries_are_grouped_by_rate(self):
        self.assertEqual(ccyb_level_groups(CCYB, TODAY).splitlines(), [
            "2% in force (1 countries): Poland",
            "1.5% in force (1 countries): Croatia",
            "0.75% in force (1 countries): Germany",
        ])

    def test_countries_are_split_by_credit_gap(self):
        df = CCYB.assign(credit_gap=CCYB["credit_gap"].where(CCYB["iso2"] != "PL", -4.0))
        positive, zero, negative, lowest = ccyb_gap_groups(df, TODAY).splitlines()
        self.assertIn("Germany gap 3.0, CCyB 0.75%", positive)
        self.assertTrue(zero.endswith("none"))
        self.assertTrue(lowest.startswith("Three lowest gaps: Poland -4.0;"))
        self.assertEqual(negative, "Negative gap (1 countries): Poland gap -4.0, CCyB 2%")

    def test_news_line_names_publisher_and_one_date(self):
        line = news_facts(pd.DataFrame([{
            "TITLE": "The EBA proposes simplifications", "PUBLISHER": "European Banking Authority (EBA)",
            "DATE": "2026-06-16", "SUMMARY": "To combine the buffers"}]))
        self.assertIn("Publisher: European Banking Authority (EBA). Published: 2026-06-16.", line)
        self.assertIn("Text: To combine the buffers", line)
        self.assertEqual(news_facts(pd.DataFrame()), "")

    def test_osii_rates_are_percent(self):
        table = osii_by_country_table(pd.DataFrame({"country": ["Austria"] * 2, "rate_numeric": [1.75, 1.0]}))
        self.assertIn("1.75", table)

    def run_with(self, task):
        analyzer = MagicMock(config={"model_name": "m"}, guard=NumberGuard())
        analyzer._clean_text.side_effect = lambda text, is_global=False: text
        sent = []
        model = MagicMock()
        model.__or__.return_value.invoke.side_effect = lambda messages: sent.append(messages[0].content[0]["text"]) or "ok"
        analyzer._get_llm.return_value = model
        with patch.object(llm_runner, "_cache", MagicMock(get=MagicMock(return_value=None))):
            return llm_runner.run_task(analyzer=analyzer, task=task), sent

    def test_single_task_sends_its_data(self):
        result, sent = self.run_with(build_osii_analysis_task("| Austria | 1.75 |"))
        self.assertEqual(result, "ok")
        self.assertIn("| Austria | 1.75 |", sent[0])

    def test_nothing_is_written_without_data(self):
        self.assertEqual(self.run_with(LLMTask(id="x", prompt="p", data=NO_DATA)), ("", []))


if __name__ == "__main__":
    unittest.main()
