"""Rows must fit the text columns that the migrations define, or the database rejects the whole table."""
import re
import sys
import unittest
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "archive"))

from etl import ETLPipeline
from supabase_migration.transformers import (
    transform_bbm_data, transform_ccyb_data, transform_osii_data, transform_syrb_data,
)


def column_limits():
    """{table: {column: max length}} after all migrations."""
    limits = {}
    for path in sorted((ROOT / "migrations").glob("*.sql")):
        sql = re.sub(r"--[^\n]*", "", path.read_text(encoding="utf-8"))
        for table, body in re.findall(r"CREATE TABLE IF NOT EXISTS (\w+) \((.*?)\n\);", sql, re.S | re.I):
            limits.setdefault(table, {c: int(n) for c, n in re.findall(r"^\s*(\w+) VARCHAR\((\d+)\)", body, re.M | re.I)})
        for table, column, kind, size in re.findall(
                r"ALTER TABLE (?:public\.)?(\w+)\s+ALTER COLUMN (\w+) TYPE (\w+)(?:\((\d+)\))?", sql, re.I):
            limits.setdefault(table, {}).pop(column, None)
            if kind.upper() == "VARCHAR" and size:
                limits[table][column] = int(size)
    return limits


class ColumnLimitTests(unittest.TestCase):
    def test_every_text_fits_its_column(self):
        etl = ETLPipeline(ROOT / "data", "", "", "")
        limits = column_limits()
        tables = {
            "ccyb_decisions": transform_ccyb_data(etl._process_ccyb()),
            "syrb_measures": transform_syrb_data(etl._process_syrb()),
            "bbm_measures": transform_bbm_data(etl._process_bbm()),
            "osii_banks": transform_osii_data(etl._process_osii()),
        }
        for table, rows in tables.items():
            self.assertTrue(rows, table)
            self.assertTrue(limits[table], table)
            df = pd.DataFrame(rows)
            for column, size in limits[table].items():
                if column in df:
                    longest = max(df[column].dropna().astype(str), key=len, default="")
                    with self.subTest(table=table, column=column):
                        self.assertLessEqual(len(longest), size, longest)


if __name__ == "__main__":
    unittest.main()
