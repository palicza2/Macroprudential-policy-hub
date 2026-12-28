"""Charts must also work in browsers where WebGL is switched off."""
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from visualizer import Visualizer


class WebGLTests(unittest.TestCase):
    def test_long_series_are_drawn_without_webgl(self):
        dates = pd.date_range("2015-01-01", periods=4000)
        data = {
            "agg_trend_df": pd.DataFrame({"date": dates, "n_positive": 1}),
            "bbm_trend_df": pd.DataFrame({"date": dates, "n_countries": 1}),
            "syrb_trend_df": pd.DataFrame({"date": dates, "General SyRB": 1, "Sectoral SyRB": 1}),
        }
        with tempfile.TemporaryDirectory() as folder, patch.object(Visualizer, "_save", return_value=None):
            _, figures, _, _ = Visualizer(Path(folder)).generate_all_plots(data, "2026-12-28")
        for name in ("ccyb_diffusion", "bbm_diffusion", "syrb_counts_trend"):
            self.assertEqual({trace.type for trace in figures[name].data}, {"scatter"}, name)


if __name__ == "__main__":
    unittest.main()
