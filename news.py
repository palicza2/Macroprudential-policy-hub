from __future__ import annotations

import html
import logging
import re
from datetime import datetime
from email.utils import parsedate_to_datetime
from html.parser import HTMLParser
from typing import Dict, List, Optional, Tuple
from urllib.parse import urlparse
from xml.etree import ElementTree

import pandas as pd
import requests

from llm.untrusted import speaks_to_a_model

logger = logging.getLogger(__name__)

NEWS_COLUMNS = ("TITLE", "LINK", "DATE", "SUMMARY", "PUBLISHER", "SOURCE", "DATE_SOURCE", "RETRIEVED")


# Titles and texts about macroprudential policy itself
CORE_TERMS = re.compile(
    r"macro-?prudential|countercyclical|\bccyb\b|systemic risk buffer|\bsyrb\b|borrower-based|\bbbms?\b"
    r"|loan-to-value|loan-to-income|debt-to-income|debt-service|\bo-siis?\b|\bg-siis?\b"
    r"|systemically important|capital buffer|releasable|reciproc(?:ation|ity)|buffer (?:usability|rate|guide)"
    r"|financial stability (?:review|report)|eu prudential framework",
    re.I,
)
# Titles about the wider rules for bank capital and systemic risk
WIDER_TERMS = re.compile(
    r"capital (?:requirement|framework|ratio|stack)|prudential framework|own funds|(?:large|limits on|sovereign) exposures"
    r"|risk weight|credit risk framework|eu banking sector|financial stability|systemic risk|stress test|mortgage|housing market"
    r"|real estate|non-?bank|risk dashboard",
    re.I,
)
USER_AGENT = {"User-Agent": "Mozilla/5.0 (compatible; MacroprudentialHub)"}


def clean_text(text) -> str:
    """Plain text without tags, entities and invisible characters."""
    text = re.sub(r"<[^>]+>", " ", html.unescape(html.unescape(str(text or ""))))
    return re.sub(r"\s+", " ", re.sub(r"[\u200b-\u200f\ufeff]", "", text)).strip()


def news_relevance(title: str, text: str = "") -> str:
    """'core' for macroprudential policy, 'wider' for bank capital and systemic risk, '' for the rest."""
    # Only the start of the text: long speeches mention many subjects in passing
    if CORE_TERMS.search(f"{title} {text[:500]}"):
        return "core"
    return "wider" if WIDER_TERMS.search(title) else ""


def parse_feed(content: bytes) -> List[Dict[str, str]]:
    """Items of an RSS feed that have a title, a link and a date."""
    try:
        text = content.decode("utf-8")
    except UnicodeDecodeError:
        text = content.decode("cp1252", errors="replace")
    text = re.sub(r"^\s*<\?xml[^>]*\?>", "", text.lstrip("\ufeff")).strip()
    # Some feeds contain control characters or a bare "&", which XML does not allow
    text = re.sub(r"[\x00-\x08\x0b\x0c\x0e-\x1f]", "", text)
    text = re.sub(r"&(?!#\d+;|#x[0-9a-fA-F]+;|(?:amp|lt|gt|quot|apos);)", "&amp;", text)
    root = ElementTree.fromstring(text)
    items = []
    for item in root.iter("item"):
        title = clean_text(item.findtext("title"))
        # Some feeds write a double slash after the host name
        link = re.sub(r"(?<!:)//+", "/", (item.findtext("link") or "").strip())
        try:
            date = parsedate_to_datetime((item.findtext("pubDate") or "").strip()).strftime("%Y-%m-%d")
        except (TypeError, ValueError):
            date = ""
        if title and date and link.startswith("https://"):
            items.append({"TITLE": title, "LINK": link, "DATE": date, "SUMMARY": clean_text(item.findtext("description"))[:800]})
    return items


class _FirstText(HTMLParser):
    """Finds the description of a page and the first full paragraph of its main part."""

    def __init__(self):
        super().__init__()
        self.description, self.paragraph, self._buffer = "", "", None
        self._in_main = False

    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        if tag == "meta" and (attrs.get("name") or attrs.get("property")) in ("description", "og:description"):
            self.description = self.description or clean_text(attrs.get("content"))
        elif tag == "main":
            self._in_main = True
        elif tag == "p" and self._in_main and not self.paragraph:
            self._buffer = []

    def handle_data(self, data):
        if self._buffer is not None:
            self._buffer.append(data)

    def handle_endtag(self, tag):
        if tag == "p" and self._buffer is not None:
            text = clean_text("".join(self._buffer))
            self._buffer = None
            if len(text) >= 80:
                self.paragraph = text


def page_text(link: str) -> str:
    """First paragraph or description of a web page. '' for PDF files and on any error."""
    if urlparse(link).path.lower().endswith(".pdf"):
        return ""
    try:
        resp = requests.get(link, headers=USER_AGENT, timeout=20)
        resp.raise_for_status()
        parser = _FirstText()
        parser.feed(resp.content.decode("utf-8", errors="replace"))
    except requests.RequestException as exc:
        logger.warning("News page could not be read: %s (%s)", link, type(exc).__name__)
        return ""
    return (parser.paragraph or (parser.description if len(parser.description) >= 80 else ""))[:800]


def fetch_news(
    *, feeds: List[Dict[str, str]], months_back: int, max_core: int, max_wider: int,
    earlier: Optional[pd.DataFrame] = None, today: Optional[datetime] = None,
) -> pd.DataFrame:
    """Newest relevant publications from the official feeds.

    A feed reaches back only one to a few weeks, so items found by earlier builds
    are kept until they are older than months_back. Raises if no feed can be read.
    """
    today = today or datetime.now()
    first_day = (pd.Timestamp(today) - pd.DateOffset(months=months_back)).strftime("%Y-%m-%d")
    last_day = (pd.Timestamp(today) + pd.Timedelta(days=1)).strftime("%Y-%m-%d")
    rows: List[Dict[str, str]] = []
    failed = []
    for feed in feeds:
        try:
            resp = requests.get(feed["url"], headers=USER_AGENT, timeout=20)
            resp.raise_for_status()
            items = parse_feed(resp.content)
            if not items:
                raise ValueError("no items")
        except Exception as exc:
            failed.append(feed["publisher"])
            logger.warning("News feed failed: %s (%s)", feed["url"], type(exc).__name__)
            continue
        for item in items:
            rows.append({
                **item,
                "PUBLISHER": feed["publisher"],
                "SOURCE": urlparse(item["LINK"]).netloc,
                "DATE_SOURCE": "feed",
                "RETRIEVED": today.strftime("%Y-%m-%d"),
            })
    if len(failed) == len(feeds):
        raise RuntimeError("no news feed could be read")

    # Caches written before the feeds were used have no PUBLISHER and are not kept
    if earlier is not None and not earlier.empty and "PUBLISHER" in earlier.columns:
        rows = earlier[[*NEWS_COLUMNS]].to_dict("records") + rows

    kept: List[Dict[str, str]] = []
    seen: set = set()
    for row in rows:
        row["RELEVANCE"] = news_relevance(row["TITLE"], row["SUMMARY"])
        # The same text is often listed in two feeds of one authority
        keys = {row["LINK"], re.sub(r"\W+", " ", row["TITLE"].lower()).strip()}
        if row["RELEVANCE"] and first_day <= row["DATE"] <= last_day and not keys & seen:
            seen |= keys
            kept.append(row)
    kept.sort(key=lambda r: r["DATE"], reverse=True)
    chosen = [r for r in kept if r["RELEVANCE"] == "core"][:max_core]
    chosen += [r for r in kept if r["RELEVANCE"] == "wider"][:max_wider]
    for row in chosen:
        if not row["SUMMARY"]:
            row["SUMMARY"] = page_text(row["LINK"])
            row["RELEVANCE"] = news_relevance(row["TITLE"], row["SUMMARY"])
    if not chosen:
        return pd.DataFrame()
    df = pd.DataFrame(chosen)
    df["DATE_PARSED"] = pd.to_datetime(df["DATE"], errors="coerce")
    return df.sort_values("DATE_PARSED", ascending=False, kind="stable").reset_index(drop=True)


def extract_news_tags(text: str) -> List[Tuple[str, str]]:
    text = (text or "").lower()
    tag_defs = [
        ("CCyB", "ccyb", ["ccyb", "countercyclical capital buffer", "countercyclical buffer"]),
        ("SyRB", "syrb", ["syrb", "systemic risk buffer"]),
        ("BBM", "bbm", ["borrower-based", "bbm", "borrower based"]),
        ("O-SII", "osii", ["o-sii", "other systemically important institution"]),
        ("LTV", "ltv", ["ltv", "loan-to-value"]),
        ("DSTI", "dsti", ["dsti", "debt-service-to-income"]),
        ("LTI", "lti", ["lti", "loan-to-income"]),
        ("DTI", "dti", ["dti", "debt-to-income"]),
        ("Real Estate", "real-estate", ["real estate", "property", "housing", "mortgage"]),
        ("Capital", "capital", ["capital buffer", "capital requirement", "capital"]),
        ("Reciprocation", "reciprocation", ["reciprocation", "reciprocity"]),
    ]
    tags: List[Tuple[str, str]] = []
    for label, slug, terms in tag_defs:
        # Whole words only: "lti" is also part of "multi"
        if any(re.search(rf"\b{re.escape(term)}s?\b", text) for term in terms):
            tags.append((label, slug))
        if len(tags) >= 4:
            break
    return tags


def build_source_initials(source: str) -> str:
    if not source:
        return "N"
    parts = re.split(r"[\.\-]", source)
    letters = [p[0].upper() for p in parts if p]
    return "".join(letters[:2]) if letters else source[:2].upper()


def detect_countries(text: str) -> List[str]:
    text = (text or "").lower()
    countries = [
        "austria", "belgium", "bulgaria", "croatia", "cyprus", "czech republic",
        "denmark", "estonia", "finland", "france", "germany", "greece",
        "hungary", "ireland", "italy", "latvia", "lithuania", "luxembourg",
        "malta", "netherlands", "poland", "portugal", "romania", "slovakia",
        "slovenia", "spain", "sweden", "norway", "switzerland", "iceland",
        "united kingdom", "uk", "england",
    ]
    found: List[str] = []
    for country in countries:
        if re.search(rf"\b{re.escape(country)}\b", text):
            label = "United Kingdom" if country in ("uk", "england") else country.title()
            if label not in found:
                found.append(label)
        if len(found) >= 3:
            break
    return found


def news_facts(news_df: pd.DataFrame, max_items: int = 6) -> str:
    """One line per article for the AI summary, starting with who published it and when.

    Only the newest items on macroprudential policy: the summary is one short paragraph.
    """
    if news_df is None or news_df.empty or "TITLE" not in news_df.columns:
        return ""
    if "RELEVANCE" in news_df.columns and (news_df["RELEVANCE"] == "core").any():
        news_df = news_df[news_df["RELEVANCE"] == "core"]
    # A text with instructions for an AI model never reaches the prompt
    news_df = news_df[~(news_df["TITLE"].astype(str) + " " + news_df.get("SUMMARY", pd.Series("", index=news_df.index)).fillna("").astype(str)).map(speaks_to_a_model)]
    lines = []
    for _, row in news_df.head(max_items).iterrows():
        text = str(row.get("SUMMARY") or "")
        lines.append(
            f"- Publisher: {row.get('PUBLISHER') or row.get('SOURCE') or 'unknown'}. "
            f"Published: {row.get('DATE') or 'unknown'}. Title: {row['TITLE']}." + (f" Text: {text}" if text else "")
        )
    return "\n".join(lines)


def build_news_feed_html(df: pd.DataFrame) -> str:
    if df is None or df.empty:
        return "<div class='empty-state'>No news available.</div>"

    cards: List[str] = []
    for _, row in df.iterrows():
        title = html.escape(str(row.get("TITLE", "")).strip())
        summary_raw = str(row.get("SUMMARY_SHORT", "")).strip() or str(row.get("SUMMARY", "")).strip()
        summary = html.escape(summary_raw)
        link = html.escape(str(row.get("LINK", "")).strip())
        source_raw = str(row.get("SOURCE", "")).strip()
        source = html.escape(source_raw)
        publisher = html.escape(str(row.get("PUBLISHER") or "").strip())
        date_text = html.escape(str(row.get("DATE", "")).strip())
        retrieved = html.escape(str(row.get("RETRIEVED") or "").strip())

        tags = extract_news_tags(f"{row.get('TITLE', '')} {row.get('SUMMARY', '')}")
        tag_html = "".join([f"<span class='news-tag news-tag--{slug}'>{label}</span>" for label, slug in tags])
        tag_slugs = " ".join([slug for _, slug in tags])

        search_text = html.escape(f"{title} {summary} {publisher} {source}").lower()
        icon_text = build_source_initials(source)
        favicon = f"https://www.google.com/s2/favicons?domain={source_raw}&sz=64" if source_raw else ""

        country_list = detect_countries(f"{title} {summary}")
        countries_html = "".join([f"<span class='news-pill'>{html.escape(c)}</span>" for c in country_list])

        date_line = f"<span class='news-date'>Published: {date_text}</span>" if date_text else ""
        if retrieved:
            date_line += f"<span class='news-date'>Retrieved: {retrieved}</span>"

        cards.append(
            f"""
            <article class="news-card" data-tags="{tag_slugs}" data-search="{search_text}">
                <div class="news-card__header">
                    <div class="news-tags">{tag_html}</div>
                    <div class="news-meta">
                        {date_line}
                    </div>
                </div>
                <h3 class="news-title">{title or "Untitled update"}</h3>
                {f"<div class='news-countries'>{countries_html}</div>" if countries_html else ""}
                {f'<p class="news-summary">{summary}</p>' if summary else ""}
                <div class="news-divider"></div>
                <div class="news-actions">
                    <div class="news-source">
                        <span class="news-source__icon">
                            {f'<img class="news-source__favicon" src="{favicon}" alt="">' if favicon else icon_text}
                        </span>
                        <span>{publisher or source or "Source"}</span>
                    </div>
                    <a class="news-link" href="{link}" target="_blank" rel="noopener">
                        <span class="news-link__icon" aria-hidden="true"><i data-lucide="share-2"></i></span>
                        Read original
                    </a>
                </div>
            </article>
            """
        )

    return f"<div class='news-feed'>{''.join(cards)}</div>"

