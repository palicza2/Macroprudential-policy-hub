"""SyRB entries must mean what applies today, not what applied when the ESRB wrote its file."""
import sys
import unittest
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "archive"))

from country_profiles.data_aggregators import get_current_status, get_recent_changes
from country_profiles.profile_mapper import profile_from_supabase_rows
from esrb_status import (
    CRD_V, NOT_STARTED, apply_overview, has_started, overview_syrb, parse_rate, rate_label, retire_replaced, settle_status,
)
from etl import classify_syrb_exposure
from supabase_migration.transformers import transform_syrb_data
from syrb import start_dates, syrb_changes_text, syrb_current_status, syrb_in_force

WRITTEN, TODAY = pd.Timestamp("2026-06-05"), pd.Timestamp("2026-12-28")
RRE, BOTH = "Residential Real Estate (RRE)", "Real Estate (CRE & RRE)"


def entries(*rows):
    df = pd.DataFrame(rows, columns=["iso2", "exposure_type", "date", "status", "rate_numeric"])
    df["date"] = pd.to_datetime(df["date"])
    df["revocation_date"] = pd.NaT
    df["country"] = df["iso2"]
    df["description"] = "text"
    df["syrb_type"] = df["exposure_type"].map(lambda e: "General" if e == "General" else "Sectoral")
    df["Interaction with O-SII"] = "Cumulative"
    return df


def settled(df, today=TODAY):
    return retire_replaced(settle_status(df, WRITTEN, today))


ON, OFF = "Is currently applicable", "Not active"
CASES = entries(
    ("AA", RRE, "2024-04-01", ON, 6.0), ("AA", RRE, "2026-07-01", OFF, 0.0),           # ended
    ("BB", "General", "2024-04-01", ON, 1.0), ("BB", "General", "2026-07-01", OFF, 1.0),  # renewed
    ("CC", RRE, "2023-03-28", ON, 1.5), ("CC", BOTH, "2026-06-30", OFF, 1.5),          # wider scope
    ("DD", "General", "2020-01-01", OFF, 3.0),                                          # ended long ago
    ("EE", "General", "2027-05-01", OFF, 2.0),                                          # not started
)


class StatusTests(unittest.TestCase):
    def test_entries_after_the_file_date(self):
        now = syrb_in_force(settled(CASES)).set_index("iso2")
        self.assertEqual(now["rate_numeric"].to_dict(), {"BB": 1.0, "CC": 1.5})
        self.assertEqual(now.loc["CC", "exposure_type"], BOTH)

    def test_the_day_before_the_change_the_old_buffer_applies(self):
        now = syrb_in_force(settled(CASES, pd.Timestamp("2026-06-29"))).set_index("iso2")
        self.assertEqual(now["rate_numeric"].to_dict(), {"AA": 6.0, "BB": 1.0, "CC": 1.5})
        self.assertEqual(now.loc["CC", "exposure_type"], RRE)

    def test_a_waiting_entry_is_noticed_when_it_starts(self):
        df = settled(CASES)
        self.assertEqual(df.loc[df["iso2"] == "EE", "status"].tolist(), [NOT_STARTED])
        self.assertFalse(has_started(df, TODAY))
        self.assertTrue(has_started(df, "2027-05-01"))

    def test_changes_text(self):
        text = syrb_changes_text(settled(CASES), TODAY)
        self.assertIn("set to 0%, so it ended, on 2026-07-01", text)
        self.assertIn("renewal of a buffer at the same rate", text)
        self.assertIn("same rate as before, extended to more exposures", text)
        self.assertNotIn("Not active", text)
        self.assertNotIn("EE", text)


class RateTests(unittest.TestCase):
    def test_descriptions(self):
        for text, rate in [
            ("SRB of between 0.5% and 3% for 7 O-SIIs", 3.0),
            ("set at 0 percent, 1 percent or 2 percent, according to loans", 2.0),
            ("the SyRB is confirmed up to a maximum of 2%", 2.0),
            ("changed the buffer from 9% to 6%", 6.0),
            ("to 2 percent as of 1 January 2019 and 3 percent as of 1 January 2020", 3.0),
            ("Systemic Risk Buffer (SyRB) of 7%. Exposures in the 0 to 15 percent band are left out", 7.0),
            ("Two SRB rates (1.5% and 3%) for two groups", 3.0),
            ("A SRB of 4.5% is applied to all banks", 4.5),
            ("No figure here", 0.0),
        ]:
            with self.subTest(text=text):
                self.assertEqual(parse_rate(text), rate)

    def test_labels(self):
        self.assertEqual([rate_label(0.5, 3.0), rate_label(1, 1), rate_label(0, 0)], ["0.5–3%", "1%", "0% / Inactive"])
        self.assertEqual(classify_syrb_exposure("Domestic (Faroe Islands)", "SRB"), "Faroe Islands only")


class OverviewTests(unittest.TestCase):
    DATE = pd.Timestamp("2026-09-30")

    def test_overview_has_the_last_word(self):
        df = entries(("AA", "General", "2019-01-01", ON, 3.0), ("BB", "General", "2025-01-01", ON, 0.5))
        df.loc[0, "Interaction with O-SII"] = "Higher of"
        out = apply_overview(df, self.DATE, {("BB", "General"): (0.5, 1.0)})
        self.assertEqual(syrb_in_force(out)["iso2"].tolist(), ["BB"])
        self.assertEqual(out.loc[0, "revocation_date"], CRD_V)
        self.assertEqual(out.loc[1, ["rate_min", "rate_numeric"]].tolist(), [0.5, 1.0])
        self.assertEqual(start_dates(out).tolist(), ["2019-01-01", "2025-01-01 (rate changed later, by 2026-09-30)"])

    def test_recent_changes_cover_a_full_year(self):
        start = pd.Timestamp.now().normalize() - pd.DateOffset(months=12)
        df = apply_overview(retire_replaced(entries(("AA", "General", start, ON, 1.0))), None, {})
        self.assertEqual([c["change"] for c in get_recent_changes("AA", {"syrb_df": df})], ["Activated: 1.00%"])

    def test_same_buffer_under_another_heading(self):
        df = entries(("AA", RRE, "2026-01-01", ON, 1.0))
        now = syrb_in_force(apply_overview(df, self.DATE, {("AA", "General"): (0.0, 1.0)}))
        self.assertEqual(now[["syrb_type", "rate_min", "rate_numeric"]].values.tolist(), [["Sectoral", 0.0, 1.0]])

    def test_an_entry_newer_than_the_overview_is_kept(self):
        df = entries(("AA", "General", "2026-11-01", ON, 2.0))
        self.assertEqual(len(syrb_in_force(apply_overview(df, self.DATE, {("ZZ", "General"): (1.0, 1.0)}))), 1)

    def test_without_an_overview_nothing_is_removed(self):
        self.assertEqual(len(syrb_in_force(apply_overview(CASES, None, {}))), len(syrb_in_force(CASES)))

    def test_too_few_countries_are_not_trusted(self):
        raw = pd.DataFrame([["Combined buffer requirements as of 30 September 2026"] + [None] * 10] + [[None] * 11] * 3
                           + [["Country"] + [None] * 6 + ["(sectoral) SyRB", None, None, "Additional"]]
                           + [["Finland", None, None, 0.025, 0, None, None, "All banks: 1.0%", None, None, None]])
        self.assertEqual(overview_syrb(raw), (None, {}))


class SameRuleTests(unittest.TestCase):
    def test_database_rows_give_the_same_profile(self):
        df = apply_overview(settled(CASES), None, {})
        for iso2 in df["iso2"].unique():
            own = df[df["iso2"] == iso2]
            from_file = syrb_current_status(own)
            rows = [{"sector": r["exposure_type"], "measure_type": r["syrb_type"], "rate": r["rate_numeric"],
                     "effective_date": f"{r['date']:%Y-%m-%d}", "status": r["status"]} for _, r in own.iterrows()]
            from_db = profile_from_supabase_rows(iso2, iso2, syrb_measures=rows)["current_status"]["syrb"]
            self.assertEqual(from_file, from_db)
            self.assertEqual(get_current_status(iso2, {"syrb_df": df}).get("syrb"), from_file)


if __name__ == "__main__":
    unittest.main()
