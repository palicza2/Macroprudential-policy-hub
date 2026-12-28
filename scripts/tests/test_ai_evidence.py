"""Tests for quotes given by the model, descriptions of institutions and missing credit gaps."""
import json
import sys
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

import llm_analysis
from bbm import delta_checker, ltv_builder
from bbm.dti_lti_extractor import extract_dti_lti_rule_from_item
from bbm.dti_lti_validator import validate_rules_with_ai as validate_dti
from bbm.gold import DeltaItem, KIND_CHANGED
from bbm.ltv_extractor import extract_ltv_rule_from_item
from bbm.ltv_validator import validate_rules_with_ai as validate_ltv
from ccyb import ccyb_gap_groups
from country_profiles.profile_mapper import RETIRED_AI_FIELDS, canonicalize_profile
from etl import ETLPipeline
from pipeline.writers.supabase_writer import SupabaseWriter, transform_ccyb_data
from utils.evidence import quote_in_source

SOURCE = "The limit for new loans is 4.5 times gross\n income \u2013 for \u201cfirst-time\u201d buyers. At most 15 % of loans may exceed it."


class QuoteTests(unittest.TestCase):
    def test_same_words_are_found(self):
        for quote in ("limit for new loans is 4.5 times gross income", "THE LIMIT  for new\tloans",
                      'income - for "first-time" buyers', "At most 15% of loans", '"At most 15 % of loans may exceed it."',
                      "The limit for new loans ... 15% of loans", "The limit\u2026may exceed it"):
            with self.subTest(quote=quote):
                self.assertTrue(quote_in_source(quote, SOURCE))

    def test_other_words_and_numbers_are_not(self):
        for quote in ("", None, "...", "5 times gross income", "4 times gross income", "limit for new loan", "5% of loans",
                      "The limit is 4.5 times income", "15% of loans ... 4.5 times"):
            with self.subTest(quote=quote):
                self.assertFalse(quote_in_source(quote, SOURCE))
        self.assertFalse(quote_in_source("a limit of 4", "a limit of 4.5"))
        self.assertTrue(quote_in_source("a limit of 4", "It has a limit of 4."))

    def test_quotes_in_the_last_change_report(self):
        found = []

        def collect(node):
            if isinstance(node, dict):
                if isinstance(node.get("verdict"), dict) and node["verdict"].get("evidence_excerpt"):
                    found.append((node["verdict"]["evidence_excerpt"], node["description_excerpt"]))
                node = list(node.values())
            if isinstance(node, list):
                for child in node:
                    collect(child)

        collect(json.loads((ROOT / "data" / "bbm_delta_report.json").read_text(encoding="utf-8")))
        for quote, description in found:
            if len(description) < 400:  # the report shortens longer descriptions
                self.assertTrue(quote_in_source(quote, description), quote)


class ChangeCheckerTests(unittest.TestCase):
    def verdict(self, **raw):
        item = DeltaItem(key="ltv:AT", family="ltv", country="AT", measure=None, kind=KIND_CHANGED, current_hash="h",
                         description="The binding 90% LTV limit became non-binding.", gold_row={"Legal_Form": "Binding"})
        with patch.object(delta_checker, "_invoke_chunk", return_value=[raw]):
            return delta_checker.check_gold_deltas([item], MagicMock())["ltv:AT"]

    def test_real_quote_keeps_the_verdict(self):
        out = self.verdict(verdict="conflict", evidence_excerpt="LTV limit became non-binding", proposed_patch={"Legal_Form": "Guideline"})
        self.assertEqual((out["verdict"], out["proposed_patch"]), ("conflict", {"Legal_Form": "Guideline"}))

    def test_invented_or_missing_quote_is_unclear(self):
        for verdict in ("match", "conflict"):
            for quote in ("The limit is now 85%", ""):
                out = self.verdict(verdict=verdict, evidence_excerpt=quote, proposed_patch={"Legal_Form": "x"})
                self.assertEqual((out["verdict"], out["proposed_patch"]), ("unclear", {}))


class ExtractionTests(unittest.TestCase):
    ITEM = {"iso2": "XX", "country": "X", "measure_short": "DTI", "status": "Active", "description": "Debt may not exceed eight incomes."}

    def analyzer(self, answer):
        analyzer = llm_analysis.LLMAnalyzer.__new__(llm_analysis.LLMAnalyzer)
        analyzer._get_llm = MagicMock()
        chain = MagicMock()
        chain.invoke.return_value = json.dumps(answer)
        analyzer._get_llm.return_value.__or__.return_value = chain
        return analyzer

    def test_invented_quotes_are_emptied(self):
        for method in ("confirm_dti_lti_presence", "extract_dti_lti_fields"):
            answer = [{"evidence_excerpt": "not exceed eight incomes"}, {"evidence_excerpt": "at most nine incomes"}, "broken"]
            out = getattr(self.analyzer(answer), method)([self.ITEM] * 3)
            self.assertEqual(out, [answer[0], {"evidence_excerpt": ""}, "broken"])

    def test_extracted_limit_needs_a_quote(self):
        for quote, limit in (("not exceed eight incomes", 8.0), ("nine incomes", None)):
            analyzer = self.analyzer([{"limit_standard": 8, "evidence_excerpt": quote}])
            rule = extract_dti_lti_rule_from_item(self.ITEM, self.ITEM["description"], analyzer)
            self.assertEqual(rule.limit_standard, limit)

    def test_dti_corrections_need_a_quote(self):
        for quote, limit in (("not exceed eight incomes", 8.0), ("nine incomes", None), (None, None)):
            rule = extract_dti_lti_rule_from_item(self.ITEM, self.ITEM["description"], self.analyzer([{}]))
            analyzer = MagicMock()
            analyzer.validate_dti_lti_rules.return_value = [{"limit_standard": 8, "evidence": quote}]
            out = validate_dti([rule], analyzer, {f"XX_{rule.measure_code.value}": self.ITEM["description"]})
            self.assertEqual([r.limit_standard for r in out], [limit])

    def test_ltv_corrections_need_a_quote(self):
        item = {"iso2": "XX", "country": "X", "status": "Active", "description": "The LTV limit is 80% for owner-occupiers."}
        for quote, quota in (("limit is 80% for owner-occupiers", "15%"), ("the limit is 90%", None)):
            rule = extract_ltv_rule_from_item(item, None)
            analyzer = MagicMock()
            analyzer.validate_ltv_rules.return_value = [{"exception_quota": "15%", "evidence": quote}]
            self.assertEqual(validate_ltv([rule], [item], analyzer)[0].exception_quota, quota)

    def test_ltv_rule_is_checked_against_its_own_description(self):
        items = [{"iso2": "AA", "description": "no rule"}, {"iso2": "BB", "description": "LTV 80%"}]
        rule = MagicMock(country_iso2="BB")
        with patch.object(ltv_builder, "build_ltv_items", return_value=items), \
                patch.object(ltv_builder, "extract_ltv_rule_from_item", side_effect=[None, rule]), \
                patch.object(ltv_builder, "rules_to_dataframe", return_value=pd.DataFrame()), \
                patch.object(ltv_builder, "validate_rules_with_ai", side_effect=lambda rules, *a: rules) as validate:
            ltv_builder.build_ltv_comparison_df_structured(pd.DataFrame(), MagicMock(), final_validation_with_search=False)
        self.assertEqual(validate.call_args.args[:2], ([rule], [items[1]]))


class InstitutionTests(unittest.TestCase):
    OLD = {"legal_basis": "MNB Act", "source_url": "https://www.mnb.hu/", "key_regulations": None, "ai_description": "text",
           "ai_confidence_score": 1.0, "ai_grounding_notes": "n", "ai_sources_cited": ["legal basis in data"]}

    def test_score_and_sources_of_the_model_are_dropped(self):
        inst = canonicalize_profile({"country": "Hungary", "iso2": "HU", "institutional_setup": self.OLD})["institutional_setup"]
        self.assertEqual(inst, {"legal_basis": "MNB Act", "source_url": "https://www.mnb.hu/", "key_regulations": [], "ai_description": "text"})

    def test_model_is_not_asked_for_them(self):
        analyzer = llm_analysis.LLMAnalyzer.__new__(llm_analysis.LLMAnalyzer)
        analyzer.config = {"model_name": "m"}
        with patch.object(llm_analysis, "_cache") as cache:
            cache.get.return_value = '{"description": "<p>The MNB decides.</p>", "confidence_score": 1.0}'
            text = analyzer.generate_institutional_description("Hungary", {"legal_basis": "MNB Act"})
            prompt = cache.get.call_args.kwargs["prompt"]
        self.assertEqual(text, "<p>The MNB decides.</p>")
        for word in ("confidence", "sources_cited", "grounding"):
            self.assertNotIn(word, prompt)

    def test_old_values_are_cleared_in_the_database(self):
        writer = SupabaseWriter(enabled=False)
        writer.enabled, writer.client = True, MagicMock()
        self.assertEqual(writer.write_institutional_setup({"Hungary": {"iso2": "HU", "institutional_setup": self.OLD}}), 1)
        record = writer.client.table.return_value.upsert.call_args.args[0]
        self.assertEqual({k: record[k] for k in RETIRED_AI_FIELDS}, dict.fromkeys(RETIRED_AI_FIELDS))
        self.assertEqual(record["legal_basis"], "MNB Act")


class CreditGapTests(unittest.TestCase):
    def test_missing_gap_stays_empty(self):
        df = ETLPipeline(ROOT / "data", "", "", "")._process_ccyb()
        missing = df["Credit Gap"].isna()
        self.assertTrue(missing.any())
        self.assertTrue(df.loc[missing, "credit_gap"].isna().all())
        self.assertTrue(df.loc[~missing, "credit_gap"].notna().all())
        self.assertEqual({r["credit_gap"] for r in transform_ccyb_data(df[missing])}, {None})

    def test_country_without_a_gap_is_named(self):
        df = pd.DataFrame({"country": ["Norway", "Poland"], "iso2": ["NO", "PL"], "rate": [2.5, 1.0], "status": ["Increase"] * 2,
                           "credit_gap": [None, 0.0], "date": pd.Timestamp("2025-01-01"), "decision_date": pd.Timestamp("2024-01-01")})
        text = ccyb_gap_groups(df, pd.Timestamp("2026-01-01"))
        self.assertIn("Gap of zero (1 countries): Poland", text)
        self.assertIn("Gap not reported: Norway", text)
        self.assertNotIn("nan", text)


if __name__ == "__main__":
    unittest.main()
