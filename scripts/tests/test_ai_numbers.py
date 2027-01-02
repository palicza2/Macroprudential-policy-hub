"""Tests for the check that every number in an AI text is in the input the model received."""
import json
import sys
import tempfile
import unittest
from datetime import date
from pathlib import Path
from unittest.mock import MagicMock, patch

import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

import llm_analysis
import llm_runner
from country_profiles.profile_mapper import merge_profiles
from llm.number_guard import RETRIES, NumberGuard
from llm_analysis import LLMAnalyzer, bbm_table, ccyb_decision_facts
from llm_tasks import LLMTask, build_chart_tasks, build_global_task, build_news_task, build_section_tasks
from pipeline import orchestrator
from pipeline.manifest import LLM_RELATIVE
from pipeline.quality_gate import QualityGateError, check_ai_numbers
from pipeline.stages.ai_stage import AIStage
from utils.number_check import check_numbers

TODAY = date(2026, 12, 28)

CHANGES = (
    "CCyB increases that took effect in the last 12 months (3 of 30 countries): Portugal from 0% to 0.75% on 2026-01-01; "
    "Belgium from 1% to 1.25% on 2026-07-01; Poland from 1% to 2% on 2026-09-30.\n"
    "Announced CCyB rates that do NOT apply yet: Croatia 2% from 2027-01-01; Bulgaria 2.25% from 2027-04-01."
)
LEVELS = "2.5% in force (3 countries): Denmark, Iceland, Norway\n0% in force (5 countries): Austria, Finland, Italy, Liechtenstein, Malta"
GAPS = "Positive gap (1 countries): Poland gap 19.6, CCyB 2%\nNegative gap (2 countries): Norway gap -6.4, CCyB 2.5%; Ireland gap -98.8, CCyB 1.5%"
TABLE = (
    "| country   | rate (%)   | banks with a buffer | applies from |\n|:---|:---|---:|:---|\n"
    "| Germany   | 2          | 15 | 2025-05-01 |\n| Hungary   | 0-1        | 7  | 2026-01-01 |"
)
SETUP = (
    "- legal_basis: Financial Market Authority Act (FMABG), section 13; Banking Act (BWG), section 23a; Law 4261/2014\n"
    "- key_regulations: Law of 25 April 2014; Regulation (EU) No 575/2013"
)


def rejected(text, source):
    return [p.number for p in check_numbers(text, source, TODAY)]


class SupportedTextTests(unittest.TestCase):
    """Correct texts must pass: a false alarm stops the build."""

    def assert_passes(self, source, *texts):
        for text in texts:
            with self.subTest(text=text):
                self.assertEqual(rejected(text, source), [])

    def test_rates_in_different_formats(self):
        self.assert_passes(
            CHANGES, "Belgium raised its rate from 1.0% to 1.25 percent.", "Belgium: from 1.00 per cent to 1.250 %.",
            "Belgium went from one percent to 1,25%.", "<p><b>Belgium</b>&nbsp;now has 1.25&nbsp;%.</p>",
        )

    def test_counts_as_words_and_digits(self):
        self.assert_passes(CHANGES, "Three countries raised it.", "3 of 30 European countries raised it.")
        self.assert_passes("nine countries, 12 banks", "9 countries and twelve banks.")
        self.assert_passes("28 countries", "Twenty-eight countries.")

    def test_dates_in_different_formats(self):
        for given in ("2026-01-14", "14.01.2026", "14 January 2026"):
            self.assert_passes(
                given, "On January 14, 2026.", "On 14 January 2026.", "On 14th of January 2026.", "On 2026-01-14.",
                "On 14.1.2026.", "On Jan. 14, 2026.", "In January 2026.", "In January.", "In Q1 2026.",
                "In the first quarter of 2026.", "By 2026.", "On January 14.",
                "Changes in 2026: none.", "Changes (2026/Q1).",
            )
        self.assert_passes("2026-01-01 and 2026-01-14", "On 1 and 14 January 2026.")

    def test_ranges(self):
        self.assert_passes(
            "Hungary 0\u20131%, Austria 0.5-1%", "A 0-1% buffer.", "Between 0.5 and 1%.", "From 0.5% to 1 percent.", "0.5 to 1%.")
        self.assert_passes("2025-12", "In 2025-2026, up to December 2026.")

    def test_basis_and_percentage_points(self):
        self.assert_passes("up by 0.25 percentage points", "By 25 basis points.", "By 0.25pp.", "By 0.25 percentage points.")

    def test_negative_gaps(self):
        self.assert_passes(GAPS, "Norway has a gap of -6.4.", "Norway has a gap of \u22126.4.", "Norway has a negative gap of 6.4.",
                           "Ireland has the lowest gap at -98.8 percentage points.")
        self.assert_passes("investment: -10 pp vs own-use", "The limit for investment is 10 percentage points lower.")

    def test_law_numbers(self):
        self.assert_passes(SETUP, "The FMABG, section 13, and the BWG, section 23a.", "Law 4261/2014 and the Law of April 25, 2014.",
                           "Regulation (EU) No 575/2013.")

    def test_table_rows(self):
        self.assert_passes(TABLE, "Germany applies 2% to 15 banks since May 1, 2025, Hungary 0-1%.")

    def test_words_that_are_not_figures(self):
        self.assert_passes(
            "Austria", "At least one borrower-based measure.", "One of the authorities.", "A rate above zero.", "First-time buyers.",
            "The second and subsequent buyers.", "Third-party reports.", "The two authorities work together.", "CRR2 and CET1.",
            "In the last 12 months, as of December 2026.", "Over the past twelve months.")
        self.assert_passes("a rate of 1.5%", "The 1.5% points to a risk.")

    def test_year_with_a_prefix(self):
        self.assert_passes("- 2025-07-01: BBM", "Set for mid-2025.", "The level at end-2025.")

    def test_doubling_that_the_input_shows(self):
        self.assert_passes(CHANGES, "Poland doubled its rate.")
        self.assert_passes("- 2026-10-01: CCyB 0.50% \u2192 1.00%", "By doubling the buffer, banks become safer.")
        self.assertEqual(rejected("The rate tripled.", "- 2026-10-01: CCyB 0.50% \u2192 1.00%"), ["tripled"])

    def test_numbers_of_several_countries_in_one_sentence(self):
        self.assert_passes(
            CHANGES,
            "Portugal on January 1, 2026, from 0% to 0.75%; Belgium on July 1, 2026, from 1% to 1.25%.",
            "Portugal (0% to 0.75% effective 2026-01-01), Belgium (1% to 1.25%), and Poland (1% to 2%).",
            "The highest announced rate is 2.25% for Bulgaria, and Croatia follows at 2%.",
        )
        self.assert_passes(LEVELS, "The highest rate is 2.5%, applied by Denmark, Iceland, and Norway.",
                           "Austria, Finland and Italy have 0%, while Norway has 2.5%.")


class PlantedErrorTests(unittest.TestCase):
    PLANTED = [
        # source, text, the number that must be named
        (CHANGES, "Belgium raised its rate to 1.35%.", "1.35%"),
        (CHANGES, "Belgium raised its rate to 12.5%.", "12.5%"),
        (CHANGES, "Belgium raised its rate to three percent.", "three percent"),
        (CHANGES, "Belgium raised its rate to 2.25%.", "2.25%"),
        (CHANGES, "Croatia will have 2.25% and Bulgaria 2%.", "2.25%"),
        (CHANGES, "Four countries raised their rate.", "Four"),
        (CHANGES, "30% of countries raised their rate.", "30%"),
        (CHANGES, "3 of 27 countries raised their rate.", "27"),
        (CHANGES, "Poland raised its rate on September 29, 2026.", "September 29, 2026"),
        (CHANGES, "Poland raised its rate on 30 October 2026.", "30 October 2026"),
        (CHANGES, "Poland raised its rate on 2025-09-30.", "2025-09-30"),
        (CHANGES, "Poland raised its rate on 2026-07-01.", "2026-07-01"),
        (CHANGES, "Poland raised its rate in the second quarter of 2026.", "second quarter of 2026"),
        (CHANGES, "Rates have risen since 2019.", "2019"),
        (CHANGES, "Poland's rate rose by 1 percentage point.", "1 percentage point"),
        (CHANGES, "Belgium doubled its rate.", "doubled"),
        (LEVELS, "Norway doubled its rate.", "doubled"),
        (CHANGES, "Rates have risen since mid-2019.", "2019"),
        (CHANGES, "Half of the countries raised their rate.", "Half of"),
        (CHANGES, "Poland has the second-highest rate.", "second-highest"),
        (LEVELS, "Six countries have a rate of 0%.", "Six"),
        (LEVELS, "Malta has a rate of 2.5%.", "2.5%"),
        (LEVELS, "The rate is 0% for Norway, unlike in Denmark.", "0%"),
        (GAPS, "Ireland has a gap of -89.8.", "-89.8"),
        (GAPS, "Norway has a gap of 6.4.", "6.4"),
        (GAPS, "Norway has a negative gap of -6.4 and a CCyB of 2.5%, while Ireland has a gap of 98.8.", "98.8"),
        (CHANGES, "The count rose by two.", "two"),
        (GAPS, "Norway has a gap of -98.8.", "-98.8"),
        (TABLE, "Germany covers 14 banks.", "14"),
        (TABLE, "Hungary covers 15 banks.", "15"),
        (TABLE, "Hungary applies 0-2%.", "2%"),
        (SETUP, "The legal basis is section 14 of the FMABG.", "14"),
        (SETUP, "The legal basis is section 23b.", "23b"),
        (SETUP, "The legal basis is Law 4216/2014.", "4216/2014"),
        (SETUP, "Regulation (EU) No 575/2014 applies.", "575/2014"),
        ("EUR 3.5 billion", "EUR 3.5 million of loans.", "3.5 million"),
        ("", "The rate is 1%.", "1%"),
    ]

    def test_every_planted_error_is_named(self):
        for source, text, number in self.PLANTED:
            with self.subTest(text=text):
                self.assertIn(number, rejected(text, source))

    def test_message_names_the_country(self):
        problem = check_numbers("Malta has a rate of 2.5%.", LEVELS, TODAY)[0]
        self.assertEqual((problem.country, problem.reason), ("Malta", "is in the input, but not for Malta"))

    def test_date_of_another_country_from_the_published_summary(self):
        """Published on 2026-12-28: Lithuania with the start date of Malta."""
        source = "| country | measure | applies from |\n|---|---|---|\n| LT | DSTI | 2026-08-01 |\n| MT | DSTI | 2026-03-26 |"
        text = "Lithuania applied its DSTI measure from March 26, 2026. Malta applied its DSTI measure from March 26, 2026."
        problems = check_numbers(text, source, TODAY)
        self.assertEqual([(p.number, p.country) for p in problems], [("March 26, 2026", "Lithuania")])

    def test_known_limits(self):
        """Not caught, on purpose written down: right number and country, wrong meaning."""
        for source, text in (
            ("Greece: decided on 2025-10-06, applies since 2026-10-01", "Greece implemented it on October 6, 2025."),
            (CHANGES, "Belgium lowered its rate from 1.25% to 1%."),
            (CHANGES, "Many countries raised their rate."),
            (CHANGES, "The rate rose to 2.25%."),  # no country in the sentence
        ):
            with self.subTest(text=text):
                self.assertEqual(rejected(text, source), [])


class DecisionFactsTests(unittest.TestCase):
    DECISIONS = pd.DataFrame({
        "COUNTRY": ["HR", "GR", "CY", "HR"],
        "ANNOUNCEMENT": ["2026-09-30", "2025-10-06", "2025-01-10", "2025-12-05"],
        "IMPLEMENTATION": ["2027-10-01", "2026-10-01", "2026-01-14", "2027-01-01"],
        "NEW_RATE": ["2.25%", "0.50%", "1.50%", "2.00%"], "PREVIOUS_RATE": ["2.00%", "0.25%", "1.00%", "1.50%"],
        "CHANGE": ["+0.25%", "+0.25%", "+0.50%", "+0.50%"], "JUSTIFICATION": ["credit growth", "", None, "house prices"],
    })

    def test_each_date_says_what_it_is(self):
        facts = ccyb_decision_facts(self.DECISIONS, today=TODAY)
        self.assertIn("Greece: an increase of the CCyB rate from 0.25% to 0.5% (0.25 percentage points), decided on 2025-10-06, "
                      "applies since 2026-10-01 and is in force today. No reasons given.", facts)
        self.assertIn("Croatia: an increase of the CCyB rate from 2% to 2.25% (0.25 percentage points), decided on 2026-09-30, "
                      "applies only from 2027-10-01 and is NOT in force today. Reasons given: credit growth.", facts)
        for day in self.DECISIONS["ANNOUNCEMENT"]:
            self.assertEqual(facts.count(day), facts.count(f"decided on {day}"))
        for day in self.DECISIONS["IMPLEMENTATION"]:
            self.assertEqual(facts.count(day), facts.count(f"applies since {day}") + facts.count(f"applies only from {day}"))

    def test_counts_are_worked_out(self):
        facts = ccyb_decision_facts(self.DECISIONS, today=TODAY)
        self.assertIn("RATE CHANGED BY A RECENT DECISION, IN FORCE TODAY: 2 countries: Cyprus, Greece\n", facts)
        self.assertIn("ANNOUNCED, NOT IN FORCE TODAY: 1 country: Croatia (2 steps)\n", facts)

    def test_steps_of_one_country_follow_each_other(self):
        facts = ccyb_decision_facts(self.DECISIONS, today=TODAY)
        self.assertLess(facts.index("applies only from 2027-01-01"), facts.index("applies only from 2027-10-01"))
        self.assertIn("only the latest 4 CCyB decisions", facts)

    def test_total_is_given_next_to_the_recent_decisions(self):
        ccyb = pd.DataFrame({"country": ["Greece", "Norway", "Malta"], "rate": [0.5, 2.5, 0.0], "date": pd.to_datetime(["2020-01-01"] * 3)})
        self.assertIn("In total 2 of 3 countries have a CCyB above 0% in force today.",
                      ccyb_decision_facts(self.DECISIONS, ccyb, today=TODAY))

    def test_rate_applies_from_its_first_day(self):
        self.assertIn("2027-01-01 and is in force", ccyb_decision_facts(self.DECISIONS, today="2027-01-01"))
        self.assertIn("2027-01-01 and is NOT", ccyb_decision_facts(self.DECISIONS, today="2026-12-31"))

    def test_unchanged_and_unknown_rates(self):
        df = self.DECISIONS.head(2).assign(PREVIOUS_RATE=["2.25%", "N/A"], CHANGE=["+0.00%", "N/A"])
        facts = ccyb_decision_facts(df, today=TODAY)
        self.assertIn("an unchanged CCyB rate of 2.25%", facts)
        self.assertIn("a CCyB rate of 0.5%, decided", facts)

    def test_no_decisions(self):
        self.assertEqual(ccyb_decision_facts(pd.DataFrame()), "No numeric data available.")

    def test_borrower_based_table_has_only_the_start_date(self):
        table = bbm_table(pd.DataFrame({
            "country": ["Malta"], "measure_type": ["DSTI"], "description": ["a\nb"], "date": pd.to_datetime(["2026-03-26"]),
            "Decision made on": pd.to_datetime(["2026-02-01"]), "revocation_date": pd.to_datetime([None]),
        }))
        self.assertIn("applies from", table)
        self.assertIn("a b", table)
        self.assertNotIn("2026-02-01", table)


class GuardTests(unittest.TestCase):
    def write(self, *answers, required=True):
        guard, asked = NumberGuard(), []

        def ask(note):
            asked.append(note)
            return answers[len(asked) - 1]
        return guard.write("text", LEVELS, ask, required=required), guard, asked

    def test_right_text_is_asked_once(self):
        text, guard, asked = self.write("Norway has 2.5%.")
        self.assertEqual((text, asked, guard.report()), ("Norway has 2.5%.", [""], {"checked": 1, "problems": []}))

    def test_wrong_number_is_named_in_the_next_request(self):
        text, guard, asked = self.write("Malta has 2.5%.", "Malta has 0%.")
        self.assertEqual(text, "Malta has 0%.")
        self.assertIn("'2.5%' is in the input, but not for Malta", asked[1])
        self.assertEqual([(e["outcome"], e["number"], e["country"]) for e in guard.entries], [("corrected", "2.5%", "Malta")])
        check_ai_numbers(guard.blocking())

    def test_required_text_that_stays_wrong_stops_the_build(self):
        with self.assertLogs("llm.number_guard", "ERROR") as log:
            _, guard, asked = self.write(*["Malta has 2.5%."] * (RETRIES + 1))
        self.assertEqual(len(asked), RETRIES + 1)
        self.assertIn("Malta", log.output[0])
        with self.assertRaisesRegex(QualityGateError, "text: '2.5%' for Malta is in the input, but not for Malta"):
            check_ai_numbers(guard.blocking())

    def test_other_text_is_dropped(self):
        text, guard, _ = self.write(*["Malta has 2.5%."] * (RETRIES + 1), required=False)
        self.assertEqual((text, guard.entries[0]["outcome"], guard.blocking()), ("", "dropped", []))


class PipelineTests(unittest.TestCase):
    def analyzer(self, *answers):
        """An analyzer whose model gives these answers, and the prompts it was sent."""
        analyzer, prompts = LLMAnalyzer({"model_name": "m"}), []

        def invoke(messages):
            content = messages[0].content
            prompts.append(content if isinstance(content, str) else content[0]["text"])
            return answers[len(prompts) - 1]
        chain = MagicMock()
        chain.__or__.return_value.invoke.side_effect = invoke
        analyzer._get_llm = lambda temperature: chain
        return analyzer, prompts

    def run_with(self, module, call, cached=None):
        with patch.object(module, "_cache") as cache:
            cache.get.return_value = cached
            return call(), cache

    def test_main_text_is_corrected_and_only_the_right_answer_is_cached(self):
        analyzer, prompts = self.analyzer("Malta has 2.5%.", "Malta has 0%.")
        result, cache = self.run_with(
            llm_runner, lambda: llm_runner.run_task(analyzer=analyzer, task=LLMTask(id="a", prompt="p", data=LEVELS)))
        self.assertEqual(result, "Malta has 0%.")
        self.assertIn("CORRECTION", prompts[1])
        self.assertEqual([c.kwargs["response"] for c in cache.set.call_args_list], ["Malta has 0%."])

    def test_wrong_cached_text_is_not_reused(self):
        analyzer, prompts = self.analyzer("Malta has 0%.")
        result, _ = self.run_with(
            llm_runner, lambda: llm_runner.run_task(analyzer=analyzer, task=LLMTask(id="a", prompt="p", data=LEVELS)),
            cached="Malta has 2.5%.")
        self.assertEqual((result, len(prompts)), ("Malta has 0%.", 1))

    def test_blocked_text_is_not_cached(self):
        analyzer, _ = self.analyzer(*["Malta has 2.5%."] * 3)
        _, cache = self.run_with(
            llm_runner, lambda: llm_runner.run_task(analyzer=analyzer, task=LLMTask(id="a", prompt="p", data=LEVELS)))
        cache.set.assert_not_called()
        self.assertEqual(len(analyzer.guard.blocking()), 1)

    def test_profile_text_is_dropped_with_its_country(self):
        analyzer, _ = self.analyzer(*["The CCyB is 9%."] * 3)
        text, cache = self.run_with(llm_analysis, lambda: analyzer.summarize_text("CCyB: 1%", "x", "country_profile_malta", "Malta"))
        self.assertEqual(text, "")
        cache.set.assert_not_called()
        entry = analyzer.guard.entries[0]
        self.assertEqual((entry["text"], entry["country"], entry["number"]), ("country_profile_malta", "Malta", "9%"))

    def test_institutional_text(self):
        wrong, right = ('{"description": "Based on section %d."}' % n for n in (14, 13))
        analyzer, _ = self.analyzer(wrong, right)
        text, _ = self.run_with(
            llm_analysis, lambda: analyzer.generate_institutional_description("Austria", {"legal_basis": "FMABG, section 13"}))
        self.assertEqual(text, "Based on section 13.")

    def test_dropped_description_is_not_filled_with_an_old_one(self):
        merged = merge_profiles({"institutional_setup": {"legal_basis": "x", "ai_description": ""}},
                                {"institutional_setup": {"legal_basis": "x", "ai_description": "old"}})
        self.assertEqual(merged["institutional_setup"]["ai_description"], "")

    def test_keywords_and_news_items(self):
        analyzer, _ = self.analyzer('["Rate of 2%.", "Rate of 3%."]')
        self.assertEqual(analyzer._checked_keywords("all banks, maximum 3%", "At most 2% for all banks"), "all banks")
        items, _ = self.run_with(llm_analysis, lambda: analyzer.summarize_news_items(["The rate is 2%", "The rate is 4%"]))
        self.assertEqual(items, ["Rate of 2%.", ""])

    def test_numbers_in_the_instructions_do_not_count_as_input(self):
        tasks = build_section_tasks({}, "facts") + [build_global_task({}, "facts")]
        for task in tasks:
            with self.subTest(task=task.id):
                self.assertTrue(task.required)
                self.assertIn(task.source, task.prompt)
                self.assertEqual(rejected("It has 4 paragraphs of 3-5 sentences.", task.source), ["4", "3", "5"])
        self.assertFalse(build_news_task("x").required)
        args = [a for a in build_chart_tasks.__annotations__ if a != "return"]
        self.assertTrue(all(t.required for t in build_chart_tasks(**dict.fromkeys(args, "table"))))

    def test_revision_with_a_new_number_is_not_used(self):
        stage = AIStage.__new__(AIStage)
        stage.analyzer = MagicMock(guard=NumberGuard())
        stage.analyzer.guard.sources = {"a": LEVELS, "b": LEVELS}
        before = {"a": "Norway has 2.5%.", "b": "Malta has 0%."}
        after = {"a": "Norway has 3%.", "b": "Malta still has 0%."}
        self.assertEqual(stage._keep_checked(before, after), {"a": "Norway has 2.5%.", "b": "Malta still has 0%."})

    def test_check_is_part_of_the_code_fingerprint(self):
        self.assertLessEqual({"utils/number_check.py", "utils/countries.py", "llm/number_guard.py"}, set(LLM_RELATIVE))

    def test_run_report_after_a_stop(self):
        runner = orchestrator.PipelineOrchestrator.__new__(orchestrator.PipelineOrchestrator)
        runner.supabase_writer = MagicMock()
        runner.supabase_writer.report.return_value = {"enabled": False, "written": {}, "failed": {}}
        runner.number_guard = NumberGuard()
        runner.number_guard.write("text", LEVELS, lambda note: "Malta has 2.5%.", required=True)
        runner._run = lambda *args: check_ai_numbers(runner.number_guard.blocking())
        with tempfile.TemporaryDirectory() as tmp, patch.object(orchestrator, "RUN_REPORT_PATH", Path(tmp) / "r.json"):
            with self.assertRaises(QualityGateError):
                runner.run()
            report = json.loads((Path(tmp) / "r.json").read_text(encoding="utf-8"))
        self.assertIn("'2.5%' for Malta", report["stopped"])
        problem = report["ai_numbers"]["problems"][0]
        self.assertEqual([problem[k] for k in ("text", "number", "country", "outcome")], ["text", "2.5%", "Malta", "blocking"])


if __name__ == "__main__":
    unittest.main()
