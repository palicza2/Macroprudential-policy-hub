"""Checks of data/institutional_setup.json: complete, consistent, and accepted by the database."""
import json
import sys
import unittest
from pathlib import Path
from urllib.parse import urlparse

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from country_profiles.data_aggregators import get_institutional_setup
from country_profiles.profile_mapper import merge_profiles

EEA = set("AT BE BG HR CY CZ DK EE FI FR DE GR HU IE IT LV LT LU MT NL PL PT RO SK SI ES SE IS LI NO".split())
# Column widths from migrations/015_institutional_setup.sql
MAX_LENGTH = {
    "macroprudential_authority": 300,
    "designated_authority": 300,
    "decision_making_body": 300,
    "relationship_to_cb": 200,
}
TEXT_FIELDS = [*MAX_LENGTH, "institutional_model", "legal_basis", "source_url"]


class InstitutionalSetupDataTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.setup = json.loads((ROOT / "data" / "institutional_setup.json").read_text(encoding="utf-8"))

    def test_covers_the_eea(self):
        self.assertEqual(set(self.setup), EEA)

    def test_every_field_is_filled_and_fits_the_database(self):
        for iso2, row in self.setup.items():
            with self.subTest(iso2):
                for field in TEXT_FIELDS:
                    self.assertTrue(row[field].strip(), field)
                self.assertTrue(row["key_regulations"])
                for field, limit in MAX_LENGTH.items():
                    self.assertLessEqual(len(row[field]), limit, field)

    def test_model_agrees_with_the_authorities(self):
        """'unified' means that the same institutions have both roles."""
        for iso2, row in self.setup.items():
            with self.subTest(iso2):
                same = row["macroprudential_authority"] == row["designated_authority"]
                self.assertEqual(row["institutional_model"], "unified" if same else "separate")

    def test_links_are_web_addresses(self):
        for iso2, row in self.setup.items():
            with self.subTest(iso2):
                url = urlparse(row["source_url"])
                self.assertIn(url.scheme, ("http", "https"))
                self.assertIn(".", url.netloc)

    def test_file_wins_over_an_older_database_row(self):
        for iso2, row in self.setup.items():
            with self.subTest(iso2):
                old = {field: "old" for field in TEXT_FIELDS}
                merged = merge_profiles(
                    {"iso2": iso2, "institutional_setup": get_institutional_setup("", {}, iso2=iso2)},
                    {"iso2": iso2, "institutional_setup": old},
                )["institutional_setup"]
                for field in TEXT_FIELDS:
                    self.assertEqual(merged[field], row[field], field)


if __name__ == "__main__":
    unittest.main()
