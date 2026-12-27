"""Tests for the publish guards and the SyRB parser (regression: pandas 3 blanks)."""
import sys
import unittest
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from etl import ETLPipeline
from pipeline.quality_gate import (
    REQUIRED_ANALYSES, REQUIRED_TABLES, QualityGateError, check_analyses, check_tables,
)


class QualityGateTests(unittest.TestCase):
    def setUp(self):
        self.tables = {k: pd.DataFrame({"a": [1]}) for k in REQUIRED_TABLES}
        self.texts = {k: "<p>ok</p>" for k in REQUIRED_ANALYSES}

    def test_complete_output_passes(self):
        check_tables(self.tables)
        check_analyses(self.texts)

    def test_empty_or_missing_table_fails(self):
        for bad in (pd.DataFrame(), None):
            with self.assertRaises(QualityGateError):
                check_tables({**self.tables, "syrb_df": bad})

    def test_missing_or_failed_text_fails(self):
        with self.assertRaises(QualityGateError):
            check_analyses({**self.texts, "executive_summary": ""})
        with self.assertRaises(QualityGateError):
            check_analyses({**self.texts, "country_profile_austria": "N/A"})


class SyrbParserTests(unittest.TestCase):
    def test_syrb_sheet_parses(self):
        etl = ETLPipeline(ROOT / "data", "", "")
        df = etl._process_syrb()
        self.assertGreater(len(df), 100)
        self.assertGreater((df["rate_numeric"] > 0).sum(), 0)


if __name__ == "__main__":
    unittest.main()
