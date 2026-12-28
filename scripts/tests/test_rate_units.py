"""Every rate is in percent: 0.5 means 0.5%, also when it is the highest rate in the table."""
import json
import re
import shutil
import subprocess
import sys
import unittest
from pathlib import Path
from unittest.mock import MagicMock

import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "archive"))

from capital_overall import build_capital_overall_df
from country_profiles.data_aggregators import get_active_measures, get_current_status
from country_profiles.profile_mapper import osii_status_from_rates
from etl import ETLPipeline, percent_cell
from llm_analysis import osii_by_country_table
from osii import build_all_sii_institutions_table_html, build_osii_table_html, prepare_osii_by_country
from supabase_migration.transformers import transform_osii_data
from utils import extract_rate

ETL = ETLPipeline(ROOT / "data", "", "")


def overview(*banks):
    """The ESRB overview sheet as pandas reads it, with one country and the given (G-SII, O-SII) cells."""
    rows = [[None] * 7 for _ in range(5)] + [["Austria"] + [None] * 5 + ["2 banks: 0.25%-0.5%"]]
    rows += [[None, f"Bank number {i}", f"LEI{i}", 0.025, 0, gsii, osii] for i, (gsii, osii) in enumerate(banks)]
    book = MagicMock()
    book.parse.return_value = pd.DataFrame(rows, dtype=object)
    return ETL._parse_capital_overview_sheet(book, "Overview of measures")


class OsiiSourceTests(unittest.TestCase):
    def test_cells(self):
        cases = [(0.0175, 1.75), (0.0045, 0.45), (0.005, 0.5), (0.0025, 0.25), (0, 0.0), ("0,005", 0.5),
                 ("0.5%", 0.5), ("1.75 %", 1.75), (" ", None), (None, None), (float("nan"), None),
                 ("10 banks: 0.45%-1.75%", None)]
        for cell, expected in cases:
            with self.subTest(cell=cell):
                self.assertEqual(percent_cell(cell), expected)

    def test_rows_match_the_ranges_written_in_the_file(self):
        """The ESRB writes each country's range as text with a % sign: an independent check of the unit."""
        raw = pd.read_excel(ETL.capital_measures_file, sheet_name="Overview of measures", header=None)
        banks = ETL._process_osii()
        checked = 0
        for name, text in zip(raw[0], raw[6]):
            ours = banks[(banks["country"] == str(name).strip()) & banks["osii_rate"].notna()]["osii_rate"]
            written = [float(r) for r in re.findall(r"(\d+(?:\.\d+)?)%", str(text))]
            if written and not ours.empty:
                with self.subTest(country=name):
                    # Some ranges are written with one decimal
                    self.assertAlmostEqual(ours.min(), min(written), delta=0.051)
                    self.assertAlmostEqual(ours.max(), max(written), delta=0.051)
                checked += 1
        self.assertGreaterEqual(checked, 25)


class OsiiBelowOnePercentTests(unittest.TestCase):
    """No bank reaches 1% here, so a guess based on the size of the values would multiply by 100."""

    def setUp(self):
        self.banks = overview((" ", 0.005), (" ", 0.0025))

    def test_buffer_stack(self):
        stack = build_capital_overall_df(ccyb_df=None, syrb_df=None, osii_df=self.banks).set_index("ISO2")
        self.assertEqual(stack.loc["AT", ["GSII/O-SII", "TOTAL"]].tolist(), [0.5, 3.0])

    def test_country_profile(self):
        data = {"osii_df": self.banks}
        status = get_current_status("Austria", data)["osii"]
        self.assertEqual((status["rate_min"], status["rate_max"], status["rate"]), (0.25, 0.5, 0.5))
        measures = get_active_measures("Austria", data)["osii"]
        self.assertEqual((measures["rate_max"], measures["rate_unit"]), (0.5, "percent"))
        self.assertEqual([bank["rate"] for bank in measures["banks"]], [0.5, 0.25])

    def test_database_rows_and_back(self):
        rates = [row["rate"] for row in transform_osii_data(self.banks)]
        self.assertEqual(rates, [0.5, 0.25])  # two decimals, so DECIMAL(5,2) keeps them
        for status in (osii_status_from_rates({"total_rate": 0.5}, rates), osii_status_from_rates({"total_rate": 0.5})):
            self.assertEqual(status["rate_max"], 0.5)

    def test_tables(self):
        self.assertRegex(osii_by_country_table(self.banks), r"Austria\s*\|\s*0\.5\s*\|\s*2")
        by_country = prepare_osii_by_country(self.banks)
        self.assertEqual(set(by_country["Austria"]["rate_unit"]), {"percent"})
        for html in (build_osii_table_html(by_country, "Austria"), build_all_sii_institutions_table_html(self.banks)):
            self.assertIn("0.50%", html)
            self.assertIn("0.25%", html)
        self.assertEqual(self.banks["rate_text"].tolist(), ["0.50%", "0.25%"])

    def test_gsii_uses_the_same_unit(self):
        stack = build_capital_overall_df(ccyb_df=None, syrb_df=None, osii_df=overview((0.0075, 0.005)))
        self.assertEqual(stack["GSII/O-SII"].tolist(), [0.75])


class SyrbAndCcybTests(unittest.TestCase):
    def test_syrb_below_one_percent(self):
        rate = ETL._extract_rate_from_text("A systemic risk buffer of 0.5% applies to all exposures")
        syrb = pd.DataFrame([{"country": "Austria", "iso2": "AT", "date": "2025-01-01", "rate_numeric": rate,
                              "syrb_type": "General", "status": "Is currently applicable"}])
        stack = build_capital_overall_df(ccyb_df=None, syrb_df=syrb, osii_df=None)
        self.assertEqual(stack["SyRB"].tolist(), [0.5])

    def test_ccyb_below_one_percent(self):
        ccyb = pd.DataFrame([{"country": "Austria", "iso2": "AT", "date": pd.Timestamp("2025-01-01"),
                              "decision_date": pd.Timestamp("2024-01-01"), "rate": extract_rate(0.5)}])
        stack = build_capital_overall_df(ccyb_df=ccyb, syrb_df=None, osii_df=None)
        self.assertEqual(stack["CCyB"].tolist(), [0.5])

    def test_source_files_have_such_rates(self):
        self.assertIn(0.25, set(ETL._process_ccyb()["rate"]))
        self.assertIn(0.5, set(ETL._process_syrb()["rate_numeric"]))


@unittest.skipUnless(shutil.which("node"), "node is not installed")
class BrowserTests(unittest.TestCase):
    def run_js(self, script):
        result = subprocess.run(["node", "-e", script], capture_output=True, text=True, encoding="utf-8", timeout=60)
        self.assertEqual(result.returncode, 0, result.stderr)
        return json.loads(result.stdout.strip().splitlines()[-1])

    def test_bank_rates_use_the_stated_unit(self):
        code = (ROOT / "assets" / "app.js").read_text(encoding="utf-8")
        function = re.search(r"function osiiPercent\(.*?\n}", code, re.S).group(0)
        # A page built before the unit was added has fractions
        out = self.run_js(function + "; console.log(JSON.stringify([osiiPercent(0.5, 'percent'), "
                                     "osiiPercent(0.0175).toFixed(2), osiiPercent(0.0025).toFixed(2)]))")
        self.assertEqual(out, [0.5, "1.75", "0.25"])

    def test_database_rate_below_one_percent(self):
        path = json.dumps(str(ROOT / "assets" / "supabase-client.js"))
        out = self.run_js("""
            const rows = {countries: [{iso2: 'AT', country_name: 'Austria'}],
                          mv_latest_osii_snapshot: [{country_iso2: 'AT', total_rate: 0.5}]};
            const print = console.log;
            console.log = () => {};
            global.window = {SUPABASE_URL: 'http://db.test', SUPABASE_KEY: 'k'};
            const code = require('fs').readFileSync(%s, 'utf8');
            new Function('rows', 'print', code + `;
                initSupabaseClient = () => ({});
                fetchFromSupabase = async table => rows[table] || [];
                fetchCountryProfile('AT').then(p => print(JSON.stringify(p.current_status.osii)));
            `)(rows, print);
        """ % path)
        self.assertEqual((out["rate"], out["rate_display"]), (0.5, "0.50%"))


if __name__ == "__main__":
    unittest.main()
