"""Tests for the calculations behind notebooks/ccyb_credit_gap.ipynb."""
import sys
import unittest
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "notebooks"))

import ccyb_credit_gap as cg

COLS = ["announced", "applies", "rate", "setting", "gap", "guide", "extra_gap"]


def decisions(country, *items, first_row=2):
    df = pd.DataFrame([dict(zip(COLS, item)) for item in items])
    df["country"] = country
    df["announced"] = pd.to_datetime(df["announced"])
    df["applies"] = pd.to_datetime(df["applies"])
    df["decision"] = df["announced"]
    df["reference"] = df["announced"] - pd.Timedelta(days=90)
    df["extra_guide"] = float("nan")
    df["text"] = ""
    df["excel_row"] = range(first_row, first_row + len(df))
    return df


def gaps(*items):
    """Quarterly confirmations with the given (gap, guide, national gap)."""
    dates = pd.date_range("2018-03-31", periods=len(items), freq="QE")
    return decisions("X", *[(d, d, 0.0, "Confirmation", *item) for d, item in zip(dates, items)])


class RuleTest(unittest.TestCase):
    def test_rule(self):
        result = cg.rule_guide(pd.Series([-34.0, 2.0, 4.0, 6.0, 10.0, 19.6]))
        self.assertEqual(result.tolist(), [0.0, 0.0, 0.625, 1.25, 2.5, 2.5])

    def test_missing_gap_has_no_guide_and_does_not_deviate(self):
        self.assertTrue(cg.rule_guide(pd.Series([float("nan")])).isna().all())
        self.assertTrue(cg.deviating_guides(gaps((None, 1.0, None), (1.0, 0.0, None))).empty)

    def test_rounding_up_to_a_quarter_is_not_a_deviation(self):
        self.assertTrue(cg.deviating_guides(gaps((4.4, 1.0, None))).empty)
        self.assertEqual(len(cg.deviating_guides(gaps((4.4, 1.01, None)))), 1)


class EvidenceTest(unittest.TestCase):
    def flags(self, *items):
        row = cg.evidence(gaps(*items)).iloc[0]
        return [name for name in ("guide_only", "sign_error", "misplaced") if row[name]]

    def test_flipped_sign(self):
        self.assertEqual(self.flags((-24, 0, None), (25, 0, None), (-26, 0, None)), ["sign_error"])

    def test_wrong_guide(self):
        self.assertEqual(self.flags((-36, 0, None), (-34, 2, None), (-32, 0, None)), ["guide_only"])

    def test_swapped_columns(self):
        self.assertEqual(self.flags((-2.9, 0, 3.9), (3.8, 0, -2.7), (-3.7, 0, 3.0)), ["misplaced"])

    def test_no_pattern(self):
        self.assertEqual(self.flags((-1, 0, -0.4), (13.5, 0, 0.0), (11.5, 0, -0.2)), [])

    def test_deviation_without_verdict_is_unclear(self):
        self.assertEqual(cg.explained(gaps((13.5, 0, None))).loc[0, "cause"], "unclear")


class RatesTest(unittest.TestCase):
    df = decisions(
        "X",
        ("2018-06-30", "2019-06-30", 1.0, "Increase", 0, 0, None),
        ("2019-12-31", "2020-12-31", 2.0, "Increase", 0, 0, None),
        ("2020-03-31", "2020-03-31", 0.0, "Decrease", 0, 0, None),
    )

    def rates(self, date):
        return cg.latest_decisions(self.df, date)["rate"].iloc[0], cg.rates_in_force(self.df, date).get("X")

    def test_announced_rate_leads_the_rate_in_force(self):
        self.assertEqual(self.rates("2018-12-31"), (1.0, None))
        self.assertEqual(self.rates("2020-01-31"), (2.0, 1.0))

    def test_a_release_cancels_an_increase_that_had_not_started(self):
        self.assertEqual(self.rates("2020-03-31"), (0.0, 0.0))
        self.assertEqual(self.rates("2021-06-30"), (0.0, 0.0))

    def test_panel_uses_only_what_was_known(self):
        panel = cg.quarterly_panel(self.df, "2020-06-30").set_index("date")
        self.assertEqual(panel.index.min(), pd.Timestamp("2018-06-30"))
        self.assertEqual(panel.loc["2019-12-31", ["announced_rate", "in_force"]].tolist(), [2.0, 1.0])
        self.assertAlmostEqual(panel.loc["2020-06-30", "guide_age_years"], 181 / 365.25)


class SourceFileTest(unittest.TestCase):
    """
    The pipeline refreshes the file, and these tests run before each build. So they must also pass
    when the ESRB corrects one of these rows or adds a new one that deviates (it is then `unclear`).
    """

    @classmethod
    def setUpClass(cls):
        cls.df = cg.load_decisions()

    def test_file_is_read(self):
        self.assertGreater(len(self.df), 600)
        self.assertFalse(self.df[["country", "announced", "applies", "rate"]].isna().any().any())

    def test_every_deviating_guide_is_explained_or_unclear(self):
        out = cg.explained(self.df)
        self.assertEqual(len(out), len(cg.deviating_guides(self.df)))
        self.assertLessEqual(set(out["cause"]), {cg.SOURCE_ERROR, cg.NATIONAL_CHOICE, "unclear"})
        self.assertTrue((out.loc[out["cause"] != "unclear", "why"] != "").all())
        self.assertFalse(out["why"].str.contains(r"\bnan\b|[{}]").any())

    def test_verdicts_agree_with_the_pattern_in_the_file(self):
        flag = {"sign of the gap": "sign_error", "guide": "guide_only",
                "national gap in the standard column": "misplaced", "standard and national gap swapped": "misplaced"}
        out = cg.explained(self.df)
        for row in out[out["cause"] != "unclear"].to_dict("records"):
            expected = flag.get(row["field"])
            for name in ("sign_error", "guide_only", "misplaced"):
                self.assertEqual(row[name], name == expected, (row["country"], row["decision"], name))

    def test_national_choices_follow_the_rule_on_the_national_gap(self):
        out = cg.explained(self.df)
        choice = out[out["cause"] == cg.NATIONAL_CHOICE]
        self.assertTrue((cg.rule_guide(choice["extra_gap"]) == choice["guide"]).all())

    def test_correction_removes_the_source_errors_and_nothing_else(self):
        before = cg.explained(self.df)
        left = set(cg.deviating_guides(cg.corrected(self.df))["excel_row"])
        self.assertEqual(left, set(before.loc[before["cause"] != cg.SOURCE_ERROR, "excel_row"]))

    def test_neutral_countries_exist_in_the_file(self):
        self.assertEqual(len(cg.NEUTRAL_TARGET), 17)
        self.assertLessEqual(set(cg.NEUTRAL_TARGET), set(self.df["country"]))


if __name__ == "__main__":
    unittest.main()
