"""News from official RSS feeds: reading, choosing and showing the items."""
import sys
import unittest
from datetime import datetime
from pathlib import Path
from unittest import mock

import pandas as pd
import requests

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import news
from config import NEWS_CONFIG

TODAY = datetime(2026, 12, 28)


def item(title, link, date="Mon, 21 Dec 2026 12:00:00 +0100", text=""):
    return f"<item><title>{title}</title><link>{link}</link><pubDate>{date}</pubDate><description>{text}</description></item>"


def feed(*items):
    return ("<?xml version='1.0' encoding='utf-8'?><rss><channel>" + "".join(items) + "</channel></rss>").encode("utf-8")


class Reply:
    def __init__(self, content):
        self.content = content

    def raise_for_status(self):
        pass


class NewsFeedTests(unittest.TestCase):
    def fetch(self, pages, earlier=None, **limits):
        def get(url, **_):
            if url not in pages:
                raise requests.ConnectionError(url)
            return Reply(pages[url])

        feeds = [{"publisher": "Authority A", "url": "https://a/rss"}, {"publisher": "Authority B", "url": "https://b/rss"}]
        settings = {"months_back": 6, "max_core": 10, "max_wider": 5, **limits}
        with mock.patch.object(news.requests, "get", get), self.assertLogs("news", "WARNING") as self.logs:
            news.logger.warning("start")
            return news.fetch_news(feeds=feeds, earlier=earlier, today=TODAY, **settings)

    def test_relevance(self):
        for title, expected in {
            "ECB updates macroprudential policy strategy": "core",
            "Notification by Banca d'Italia (Italy) on Systemic Risk Buffer (SyRB)": "core",
            "Notification on Other Systemically Important Institutions (O-SIIs)": "core",
            "No-action letter on the transitional treatment of sovereign exposures": "wider",
            "Eurosystem position paper on the reform of EU prudential framework": "core",
            "ECB selects design for new euro banknotes": "",
            "No-action letter on payment services and crypto-assets": "",
        }.items():
            self.assertEqual(news.news_relevance(title), expected, title)
        self.assertEqual(news.news_relevance("Speech", "word " * 200 + "countercyclical"), "")

    def test_feed_with_faults_is_still_read(self):
        rows = news.parse_feed(feed(
            item("\u200bBanks &amp; buffers &#8211; R&D\x0b", "https://x.eu//press//a.html"),
            item("No date", "https://x.eu/b.html", date=""),
            item("Unsafe link", "javascript:alert(1)"),
        ))
        self.assertEqual([(r["TITLE"], r["LINK"], r["DATE"]) for r in rows],
                         [("Banks & buffers \u2013 R&D", "https://x.eu/press/a.html", "2026-12-21")])

    def test_newest_first_without_old_items_and_duplicates(self):
        df = self.fetch({
            "https://a/rss": feed(
                item("CCyB decision", "https://a/1.pdf", "Tue, 01 Dec 2026 10:00:00 +0100"),
                item("Macroprudential strategy", "https://a/2.pdf"),
                item("Macroprudential review", "https://a/3.pdf", "Mon, 01 Jun 2026 10:00:00 +0100"),
            ),
            "https://b/rss": feed(item("Macroprudential  Strategy", "https://b/2.pdf")),
        })
        self.assertEqual(df["TITLE"].tolist(), ["Macroprudential strategy", "CCyB decision"])
        self.assertEqual(df["PUBLISHER"].tolist(), ["Authority A"] * 2)

    def test_earlier_items_stay_when_they_leave_the_feed(self):
        first = self.fetch({"https://a/rss": feed(item("CCyB decision", "https://a/1.pdf")),
                            "https://b/rss": feed(item("SyRB decision", "https://b/1.pdf"))})
        second = self.fetch({"https://a/rss": feed(item("O-SII decision", "https://a/9.pdf"))}, earlier=first)
        self.assertEqual(set(second["TITLE"]), {"CCyB decision", "SyRB decision", "O-SII decision"})
        self.assertIn("https://b/rss", " ".join(self.logs.output))

    def test_items_of_the_old_search_are_dropped(self):
        old = pd.DataFrame([{"TITLE": "The countercyclical capital buffer", "LINK": "https://old", "DATE": "2026-12-01"}])
        df = self.fetch({"https://a/rss": feed(item("CCyB decision", "https://a/1.pdf"))}, earlier=old)
        self.assertEqual(df["TITLE"].tolist(), ["CCyB decision"])

    def test_error_when_no_feed_works(self):
        with self.assertRaises(RuntimeError):
            self.fetch({})

    def test_wider_items_do_not_push_out_core_items(self):
        wider = [item(f"Own funds {i}", f"https://a/w{i}.pdf") for i in range(5)]
        core = item("CCyB decision", "https://a/1.pdf", "Tue, 01 Dec 2026 10:00:00 +0100")
        df = self.fetch({"https://a/rss": feed(*wider, core)}, max_wider=2)
        self.assertEqual(sorted(df["RELEVANCE"]), ["core", "wider", "wider"])
        facts = news.news_facts(df)
        self.assertIn("CCyB decision", facts)
        self.assertNotIn("Own funds", facts)

    def test_text_comes_from_the_page_when_the_feed_has_none(self):
        paragraph = "The authority today published a paper on the macroprudential framework and its buffers for banks."
        page = f"<head><meta name='description' content='Short'></head><p>Menu</p><main><p>21 December</p><p>{paragraph}</p></main>"
        df = self.fetch({"https://a/rss": feed(item("Changes to the prudential framework", "https://a/1.html")),
                         "https://a/1.html": page.encode()})
        self.assertEqual(df.loc[0, "SUMMARY"], paragraph)
        self.assertEqual(df.loc[0, "RELEVANCE"], "core")

    def test_tags_come_from_the_words(self):
        for text, expected in {
            "Notification by Portugal on borrower-based measures (BBMs)": ["bbm"],
            "Opinion on the existing systemic risk buffer": ["syrb"],
            "Notification on Other Systemically Important Institutions (O-SIIs)": ["osii"],
            "Multiple results": [],
        }.items():
            self.assertEqual([slug for _, slug in news.extract_news_tags(text)], expected, text)

    def test_card(self):
        html = news.build_news_feed_html(pd.DataFrame([{
            "TITLE": "Notification by Finland <b>", "SUMMARY": "", "SUMMARY_SHORT": "", "LINK": "https://a", "SOURCE": "a.eu",
            "PUBLISHER": "Authority A", "DATE": "2026-12-21", "RETRIEVED": "2026-12-22"}]))
        self.assertIn("Published: 2026-12-21", html)
        self.assertIn("Retrieved: 2026-12-22", html)
        self.assertIn("Finland</span>", html)
        self.assertNotIn("<b>", html)
        self.assertNotIn("news-summary", html)

    def test_settings_use_https_feeds(self):
        for entry in NEWS_CONFIG["feeds"]:
            self.assertTrue(entry["url"].startswith("https://") and entry["publisher"])


if __name__ == "__main__":
    unittest.main()
