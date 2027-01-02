"""The page head pins every library, and the exported charts fill their frame without a scrollbar."""
import re
import struct
import sys
import tempfile
import unittest
from pathlib import Path

import plotly.graph_objects as go
from jinja2 import Environment, FileSystemLoader
from plotly.offline import get_plotlyjs_version

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from exports import draw_when_visible, plotly_script_tag, write_plot_html
from pipeline.manifest import VIZ_RELATIVE

SITE = "https://map-hub.paliczek.hu/"


def page_head() -> str:
    template = Environment(loader=FileSystemLoader(str(ROOT))).get_template("report_template.html")
    html = template.render(analyses={}, plots_inline={}, plot_files={}, download_links={}, table_files={},
                           plotly_script=plotly_script_tag())
    return html.split("</head>")[0]


class LibraryTests(unittest.TestCase):
    def setUp(self):
        self.tags = re.findall(r'<script[^>]*src="https://[^>]*>', page_head())

    def test_external_scripts_have_an_exact_version_and_a_hash(self):
        self.assertEqual(len(self.tags), 3, self.tags)
        for tag in self.tags:
            self.assertNotIn("latest", tag)
            self.assertRegex(tag, r"[@-]\d+\.\d+\.\d+[/.]")
            self.assertRegex(tag, r'integrity="sha384-[A-Za-z0-9+/]{64}"')
            self.assertIn('crossorigin="anonymous"', tag)

    def test_page_and_exported_charts_load_the_version_of_the_python_package(self):
        expected = f"https://cdn.plot.ly/plotly-{get_plotlyjs_version()}.min.js"
        self.assertTrue(any(expected in tag for tag in self.tags), self.tags)
        self.assertIn(plotly_script_tag(), self.export(go.Figure()))

    def export(self, figure) -> str:
        with tempfile.TemporaryDirectory() as folder:
            write_plot_html(Path(folder), Path(folder), "chart", figure)
            return (Path(folder) / "chart.html").read_text(encoding="utf-8")

    def test_exported_chart_fills_its_frame(self):
        figure = go.Figure(layout={"title": "Buffers & <limits>"})
        html = self.export(figure)
        self.assertIn("html, body { height: 100%; margin: 0; }", html)
        self.assertIn("<h1>Buffers &amp; &lt;limits&gt;</h1>", html)
        self.assertEqual(figure.layout.title.text, "Buffers & <limits>")

    def test_chart_waits_until_it_is_visible(self):
        for html in (self.export(go.Figure()), draw_when_visible(go.Figure().to_html(full_html=False, include_plotlyjs=False))):
            outside = re.sub(r"<template>.*?</template>", "", html, flags=re.S)
            self.assertIn("Plotly.newPlot(", html)
            self.assertNotIn("Plotly.newPlot(", outside)
            self.assertIn("ResizeObserver", outside)

    def test_a_change_in_the_export_code_redraws_the_charts(self):
        self.assertIn("exports.py", VIZ_RELATIVE)


class MetaTests(unittest.TestCase):
    def setUp(self):
        self.head = page_head()

    def meta(self, name: str) -> str:
        found = re.findall(rf'<meta (?:name|property)="{re.escape(name)}" content="([^"]+)">', self.head)
        self.assertEqual(len(found), 1, name)
        return found[0]

    def test_description_and_sharing_tags(self):
        description = self.meta("description")
        self.assertLessEqual(len(description), 160)
        self.assertEqual(self.meta("og:description"), description)
        self.assertEqual(self.meta("twitter:description"), description)
        self.assertEqual(self.meta("og:url"), SITE)
        self.assertEqual(self.meta("twitter:card"), "summary_large_image")
        for name in ("og:title", "og:type", "og:image:alt", "twitter:title"):
            self.meta(name)

    def test_preview_image_exists_in_the_stated_size(self):
        url = self.meta("og:image")
        self.assertEqual(self.meta("twitter:image"), url)
        self.assertTrue(url.startswith(SITE + "assets/"))
        data = (ROOT / url.removeprefix(SITE)).read_bytes()
        self.assertEqual(struct.unpack(">II", data[16:24]), (1200, 630))
        self.assertEqual((self.meta("og:image:width"), self.meta("og:image:height")), ("1200", "630"))

    def test_favicon_files_exist(self):
        icons = re.findall(r'<link rel="icon" href="([^"]+)"', self.head)
        self.assertTrue(icons)
        for icon in icons:
            self.assertTrue((ROOT / icon).is_file(), icon)


if __name__ == "__main__":
    unittest.main()
