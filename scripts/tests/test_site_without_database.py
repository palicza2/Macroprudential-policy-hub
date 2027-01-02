"""Free database projects pause when idle: the site must stay complete without it."""
import re
import shutil
import subprocess
import sys
import unittest
from pathlib import Path
from unittest.mock import MagicMock

import httpx

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from pipeline.stages.render_stage import RenderStage


class DatabaseOfflineTests(unittest.TestCase):
    def test_build_falls_back_to_its_own_profiles(self):
        stage = RenderStage(ROOT, ROOT / "reports", {})
        stage.supabase_client = MagicMock()
        stage.supabase_client.table.return_value.select.return_value.execute.side_effect = httpx.ConnectError("paused")
        self.assertEqual(stage._fetch_countries_data_from_supabase(), {})
        self.assertEqual(stage.supabase_client.table.call_count, 1)

    @unittest.skipUnless(shutil.which("node"), "needs node")
    def test_page_shows_its_own_profile_without_asking(self):
        code = (ROOT / "assets" / "app.js").read_text(encoding="utf-8")
        start = code.index("async function loadCountryProfile")
        function = code[start:code.index("\n}\n", start) + 3]
        script = (
            "let asked = 0, drawn = 0;"
            "const window = {useSupabase: true, SupabaseClient: {isEnabled: () => true,"
            " fetchCountryProfile: async () => { asked++; throw new Error('paused'); }}, countriesData: {X: {iso2: 'XX'}}};"
            "const document = {getElementById: () => null}; console.log = console.error = console.warn = () => {};"
            "const stub = () => { drawn++; };"
            # Every helper of the page that the function calls
            + "".join(f"const {name} = stub;" for name in sorted(
                set(re.findall(r"(?<![.\w])(\w+)\(", function)) & set(re.findall(r"^(?:async )?function (\w+)\(", code, re.M))
                - {"loadCountryProfile"}))
            + function
            + "loadCountryProfile('Austria', {iso2: 'AT', current_status: {}}).then(() => { const first = asked;"
            " return loadCountryProfile('X', {}).then(() => process.stdout.write(first + ' ' + asked + ' ' + (drawn > 0))); });"
        )
        result = subprocess.run(["node", "-e", script], capture_output=True, text=True, timeout=30)
        self.assertEqual(result.stdout, "0 1 true", result.stderr[-500:])


if __name__ == "__main__":
    unittest.main()
