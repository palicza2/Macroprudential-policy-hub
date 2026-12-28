"""
Check in code that every number in an AI text comes from the input the model received.

Numbers are compared by value and by kind: a percentage is not a count, a date is not a rate.
Where the input ties a number to a country, the text must give it to the same country.

What this cannot see: a number of the right country in the wrong role (a decision date given as a start
date), a wrong direction ("raised" for "lowered"), and vague amounts ("many", "most").
"""
from __future__ import annotations

import html
import re
import unicodedata
from dataclasses import dataclass, field
from datetime import date
from typing import List, Optional

from utils.countries import NAMES, find_countries

MONTHS = ("January", "February", "March", "April", "May", "June", "July", "August", "September", "October",
          "November", "December")
_MONTH_NUMBER = {**{m: i for i, m in enumerate(MONTHS, 1)}, **{m[:3]: i for i, m in enumerate(MONTHS, 1)}, "Sept": 9}
_MONTH = r"(?P<month>" + "|".join(MONTHS) + r"|(?:Jan|Feb|Mar|Apr|Jun|Jul|Aug|Sept|Sep|Oct|Nov|Dec)\b\.?)"

_WORDS = {w: i for i, w in enumerate(
    "zero one two three four five six seven eight nine ten eleven twelve thirteen fourteen fifteen sixteen "
    "seventeen eighteen nineteen".split())}
_TENS = {w: i * 10 for i, w in enumerate("twenty thirty forty fifty sixty seventy eighty ninety".split(), 2)}
_ORDINALS = {w: i for i, w in enumerate(
    "first second third fourth fifth sixth seventh eighth ninth tenth eleventh twelfth".split(), 1)}

_UNIT_WORDS = "|".join(w for w in _WORDS if w not in ("zero", "one"))
_WORD = rf"(?:(?:{'|'.join(_TENS)})(?:-(?:one|{_UNIT_WORDS}))?|{'|'.join(_WORDS)})"
_DIGITS = r"\d{1,3}(?:,\d{3})+(?:\.\d+)?|\d+(?:[.,]\d+)?"
_NUMBER = re.compile(
    rf"(?P<sign>(?<![\w.,)%\-])[-+])?(?:(?<![\w.,])(?P<digits>{_DIGITS})|\b(?P<word>{_WORD})\b)", re.IGNORECASE)

_PERCENT = re.compile(r"\s?(?:%|per ?cent\b)", re.IGNORECASE)
_POINTS = re.compile(r"[\s-]?(?:(?:%|per ?cent|percentage)[ -]?points?\b(?! (?:to|at)\b)|p\.?p\.?s?(?!\w)|ppts?\b)", re.IGNORECASE)
_BASIS_POINTS = re.compile(r"[\s-]?(?:basis[ -]points?|bps?)\b", re.IGNORECASE)
_DURATION = re.compile(r"[\s-](?:calendar |full |consecutive )?(year|month|week|day)s?\b", re.IGNORECASE)
_MAGNITUDE = re.compile(r"\s?(thousand|million|mn|billion|bn|trillion|tn)\b", re.IGNORECASE)
_SIZE = {"thousand": 1e3, "million": 1e6, "mn": 1e6, "billion": 1e9, "bn": 1e9, "trillion": 1e12, "tn": 1e12}
_COUNTRIES = r"countries|country|member states?|states|jurisdictions|economies"
_COUNTED = (rf"{_COUNTRIES}|banks?|institutions?|measures?|buffers?|decisions?|authorities|authority|increases?|"
            r"decreases?|cuts?|changes?|limits?|instruments?|segments?|sectors?|lenders?")
# "nine European countries", but not "2 for three banks"
_COUNT = re.compile(
    rf"\s+(?:(?!(?:for|in|on|of|to|from|at|by|with|and|or|as|is|are|was|were|has|have|than|that|which|while|{_WORD})\b)"
    rf"[A-Za-z-]+\s+){{0,2}}(?P<noun>{_COUNTED})\b", re.IGNORECASE)
_LAW_BEFORE = re.compile(
    r"(?:\b(?:sections?|articles?|art\.?|paragraphs?|no\.?|nr\.?|acts?|laws?|regulations?|directives?|decrees?|"
    r"chapters?|rules?|recommendations?|annex|point)|§+)\s*\(?$", re.IGNORECASE)
_THRESHOLD_BEFORE = re.compile(
    r"\b(?:above|below|over|under|exceed(?:s|ed|ing)?|at least|at most|up to|more than|less than|higher than|lower than|"
    r"not|minimum|maximum)\s*$", re.IGNORECASE)
_THRESHOLD_AFTER = re.compile(r"\s*(?:or|and)\s+(?:more|higher|above|less|lower|below|over)\b", re.IGNORECASE)
_BACK_REFERENCE = re.compile(r"\b(?:the|these|those)\s*$", re.IGNORECASE)
_NEGATIVE_BEFORE = re.compile(r"\b(?:negative|minus|below)\b[^;]{0,30}$", re.IGNORECASE)
_NEGATIVE_AFTER = re.compile(r"\s*(?:lower|below|less|under|down)\b", re.IGNORECASE)
_JOIN = re.compile(r"\s*(?:-|,|to|or|and|,\s*(?:and|or))\s*", re.IGNORECASE)

_URL = re.compile(r"(?:https?://|www\.)\S+")
_CODE = re.compile(r"(?<![\w/:.])\d+(?:[/:]\d+(?:\.\d+)*)+(?!\w)|(?<![\w.,])\d+[a-hA-H]\b")
_DATES = [re.compile(p) for p in (
    r"(?<![\d/-])(?P<year>\d{4})-(?P<monthno>\d{1,2})-(?P<day>\d{1,2})(?:[T ]\d\d:\d\d(?::\d\d)?(?:\.\d+)?)?(?!\d)",
    r"(?<![\d/.])(?P<day>\d{1,2})(?P<sep>[./])\s?(?P<monthno>\d{1,2})(?P=sep)\s?(?P<year>\d{4})(?!\d)",
    rf"(?<![\d.,])(?P<day>\d{{1,2}})(?:st|nd|rd|th|\.)?\s+(?:of\s+)?{_MONTH}(?:,?\s+(?P<year>\d{{4}}))?(?!\w)",
    rf"\b{_MONTH}\s+(?P<day>\d{{1,2}})(?:st|nd|rd|th)?(?![\d%]|[.,]\d)(?:,?\s+(?P<year>\d{{4}})(?!\d))?",
    rf"\b{_MONTH},?\s+(?:of\s+)?(?P<year>\d{{4}})(?!\d)",
    r"(?<![\d/-])(?P<year>(?:19|20)\d{2})-(?P<monthno>0[1-9]|1[0-2])(?![\d-])",
    r"\bQ(?P<quarter>[1-4])[ /-]?(?P<year>\d{4})\b",
    r"\b(?P<year>\d{4})[ -]?Q(?P<quarter>[1-4])\b",
    r"\b(?P<quarterword>[Ff]irst|[Ss]econd|[Tt]hird|[Ff]ourth)\s+quarter(?:\s+(?:of\s+)?(?P<year>\d{4}))?\b",
    r"\bQ(?P<quarter>[1-4])\b",
    r"\b(?:[Ii]n|[Ss]ince|[Ff]rom|[Bb]y|[Uu]ntil|[Dd]uring|[Oo]f|[Ee]arly|[Mm]id|[Ll]ate|and|to)[ -](?P<month>"
    + "|".join(MONTHS) + r")\b",
    r"(?:(?<![\w.,/:-])|(?<=[a-z]-))(?P<year>(?:19|20)\d{2})(?:-(?P<year2>(?:19|20)\d{2}))?(?![\w%]|[.,/:]\d)(?!\s?(?:%|per ?cent|million|billion|bn))",
)]
# "1 and 14 January 2026": the first day belongs to the month as well
_SHARED_DAY = re.compile(rf"(?<![\d.,])(\d{{1,2}})(?=\s*(?:-|and|or|to)\s*\d{{1,2}}\s+{_MONTH}(?:\s+(\d{{4}}))?)")

_ORDINAL = re.compile(
    r"(?<![\w.,])(?P<no>\d+)(?:st|nd|rd|th)\b|\b(?P<word>third|fourth|fifth|sixth|seventh|eighth|ninth|tenth|eleventh|twelfth)\b"
    r"(?![- ](?:part|countr))", re.IGNORECASE)
# Worked out by the writer unless the input says the same
_DERIVED = re.compile(
    r"\b(?:(?P<rank>second|third|fourth|fifth)[- ](?:highest|lowest|largest|smallest)"
    r"|(?P<part>one|two|three|four)[- ](?P<of>halves|half|thirds?|quarters?|fifths?)"
    r"|(?P<half>half)\s+(?:of|the|as)\b|(?P<times>twice|doubl(?:ed|es|ing)|tripl(?:ed|es|ing)|halv(?:ed|es|ing)))\b",
    re.IGNORECASE)

# A full stop that does not end a sentence: "Jan. 14", "No. 5", "14. January"
_ABBREVIATION = re.compile(
    r"(\b(?:Jan|Feb|Mar|Apr|Jun|Jul|Aug|Sept?|Oct|Nov|Dec|[Nn]o|[Nn]r|[Aa]rt|[Pp]ara|[Ss]ec)|\b\d{1,2})\."
    r"(?=\s+(?:(?<!\d\.\s)\d|(?<=\d\.\s)(?:" + "|".join(MONTHS) + r")\b))")
_CLAUSES = re.compile(r";\s+|(?<=[.!?])\s+(?=[A-Z0-9(\"'])|\n+")


@dataclass(frozen=True)
class Number:
    kind: str  # date, percent, points, count, countries, law, code, ordinal, derived, plain, or year/month/week/day
    value: object
    raw: str
    start: int
    end: int
    threshold: bool = False


@dataclass(frozen=True)
class Problem:
    number: str
    reason: str
    sentence: str
    country: str = ""

    def __str__(self):
        return f"'{self.number}' {self.reason} (\"{self.sentence}\")"


@dataclass
class _Unit:
    """A part of the input that belongs together: a table row or one item of a list."""
    countries: set
    numbers: List[Number] = field(default_factory=list)


def _normalize(text) -> str:
    text = html.unescape(re.sub(r"</(?:p|li|div|h\d)>|<br\s*/?>", "\n", str(text or "")))
    text = unicodedata.normalize("NFKC", re.sub(r"<[^>]+>", "", text))
    text = _ABBREVIATION.sub(r"\1", text)
    return text.translate({**dict.fromkeys(map(ord, "\u2010\u2011\u2012\u2013\u2014\u2212"), "-"), 0xAD: None, 0x2019: "'"})


def _date(match) -> Optional[tuple]:
    """(year, quarter, month, day) with None for what is not given."""
    part = {k: v for k, v in match.groupdict().items() if v}
    quarter = int(part["quarter"]) if "quarter" in part else _ORDINALS.get(part.get("quarterword", "").lower())
    month = int(part["monthno"]) if "monthno" in part else _MONTH_NUMBER.get(part.get("month", "").rstrip("."))
    day = int(part["day"]) if "day" in part else None
    if (month is not None and not 1 <= month <= 12) or (day is not None and not 1 <= day <= 31):
        return None
    return int(part["year"]) if "year" in part else None, quarter or (month and (month + 2) // 3), month, day


def _value(digits, word) -> float:
    if word:
        tens, _, unit = word.lower().partition("-")
        return float(_TENS.get(tens, 0) + _WORDS.get(unit or tens, 0))
    if re.fullmatch(r"\d{1,3}(?:,\d{3})+(?:\.\d+)?", digits):
        return float(digits.replace(",", ""))
    return float(digits.replace(",", "."))


def extract_numbers(text: str) -> List[Number]:
    """Every number in a normalized text, in order."""
    found: List[Number] = []

    def take(start, end, kind, value, **more):
        nonlocal text
        found.append(Number(kind, value, text[start:end].strip(), start, end, **more))

    def blank(start, end):
        nonlocal text
        text = text[:start] + "\x00" * (end - start) + text[end:]

    for m in list(_URL.finditer(text)):
        blank(*m.span())
    for m in list(_SHARED_DAY.finditer(text)):
        month = _MONTH_NUMBER[m["month"].rstrip(".")]
        take(m.start(1), m.end(1), "date", (int(m[3]) if m[3] else None, (month + 2) // 3, month, int(m[1])))
        blank(m.start(1), m.end(1))
    for pattern in _DATES[:2]:
        for m in list(pattern.finditer(text)):
            if _date(m):
                take(*m.span(), "date", _date(m))
                blank(*m.span())
    for m in list(_CODE.finditer(text)):
        take(*m.span(), "code", m.group().lower())
        blank(*m.span())
    for pattern in _DATES[2:]:
        for m in list(pattern.finditer(text)):
            if not _date(m):
                continue
            start = m.start("month") if pattern is _DATES[-2] else m.start()
            take(start, m.end(), "date", _date(m))
            if m.groupdict().get("year2"):
                take(m.start("year2"), m.end(), "date", (int(m["year2"]), None, None, None))
            blank(start, m.end())
    for m in list(_DERIVED.finditer(text)):
        take(*m.span(), "derived", re.sub(r"[\s-]+", " ", m.group().lower()))
        blank(*m.span())
    for m in list(_ORDINAL.finditer(text)):
        take(*m.span(), "ordinal", float(m["no"] or _ORDINALS[m["word"].lower()]))
        blank(*m.span())

    loose = []
    for m in _NUMBER.finditer(text):
        value, end, kind = _value(m["digits"], m["word"]), m.end(), "plain"
        if text[end:end + 1].isalpha() and not _POINTS.match(text, end) and not _MAGNITUDE.match(text, end) \
                and not re.match(r"x\b", text[end:]) and not _BASIS_POINTS.match(text, end):
            continue  # part of a name
        size = _MAGNITUDE.match(text, end)
        if size:
            value, end = value * _SIZE[size[1].lower()], size.end()
        points, basis, percent = _POINTS.match(text, end), _BASIS_POINTS.match(text, end), _PERCENT.match(text, end)
        duration, count = _DURATION.match(text, end), _COUNT.match(text, end)
        if points:
            kind, end = "points", points.end()
        elif basis:
            kind, end, value = "points", basis.end(), value / 100
        elif percent:
            kind, end = "percent", percent.end()
        elif duration:
            kind = duration[1].lower()
        elif _LAW_BEFORE.search(text[:m.start()]):
            kind = "law"
        elif count:
            kind = "countries" if re.fullmatch(_COUNTRIES, count["noun"], re.IGNORECASE) else "count"
        word = (m["word"] or "").lower()
        if word == "one" and (kind == "plain" or re.search(r"at least\s*$", text[:m.start()], re.IGNORECASE)):
            continue  # "one of", "at least one"
        if word == "zero" and kind == "plain":
            continue  # "above zero"
        if word and _BACK_REFERENCE.search(text[:m.start()]) and kind in ("plain", "count") \
                and not re.match(r"\s+(?:\w+\s+)?banks?\b", text[end:]):
            continue  # "the two authorities" are the ones just named; "the two countries" is still a count
        if m["sign"] == "-":
            value = -value
        threshold = bool(_THRESHOLD_BEFORE.search(text[:m.start()]) or _THRESHOLD_AFTER.match(text, end))
        loose.append(Number(kind, round(value, 6), text[m.start():end].strip(), m.start(), end, threshold))
    # "0-1%", "between 1 and 2%": the unit is written once
    for i in range(len(loose) - 2, -1, -1):
        this, after = loose[i], loose[i + 1]
        if this.kind == "plain" and after.kind in ("percent", "points") and _JOIN.fullmatch(text[this.end:after.start]):
            loose[i] = Number(after.kind, this.value, this.raw, this.start, this.end, this.threshold)
    return sorted(found + loose, key=lambda n: n.start)


_TIMES = {"doubl": 2, "tripl": 3, "halv": 0.5}


def _changes(text: str, numbers: List[Number]) -> List[Number]:
    """"doubled" and the like where the text gives a rate moving from one value to another."""
    found = []
    for old, new in zip(numbers, numbers[1:]):
        if old.kind != new.kind or old.kind not in ("percent", "points") or old.value <= 0 \
                or not re.fullmatch(r"\s*(?:to|->|\u2192)\s*", text[old.end:new.start]):
            continue
        for stem, times in _TIMES.items():
            if abs(new.value - times * old.value) < 1e-9:
                found += [Number("derived", stem + end, new.raw, new.start, new.end) for end in ("ed", "es", "ing")]
    return found


def _with_changes(text: str) -> List[Number]:
    numbers = extract_numbers(text)
    return numbers + _changes(text, numbers)


def _codes(text) -> set:
    return {code for code, _, _ in find_countries(text)}


def _read_source(source: str) -> List[_Unit]:
    units, header, table_row = [], None, False
    # A line break inside a table cell continues the row
    lines: List[str] = []
    for line in _normalize(source).split("\n"):
        if lines and lines[-1].startswith("|") and not lines[-1].rstrip().endswith("|"):
            lines[-1] += " " + line.strip()
        else:
            lines.append(line)
    for i, line in enumerate(lines):
        if not line.startswith("|"):
            header = None
            for clause in _CLAUSES.split(line):
                units.append(_Unit(_codes(clause), _with_changes(clause)))
            continue
        cells = [c.strip() for c in line.strip().strip("|").split("|")]
        if re.fullmatch(r"[|:\-\s]+", line):
            continue
        if i + 1 < len(lines) and re.fullmatch(r"\|[|:\-\s]+", lines[i + 1]):
            header = [c.lower() for c in cells]
            units.append(_Unit(set(), extract_numbers(line)))
            continue
        named = [c for h, c in zip(header or [], cells) if h in ("country", "iso2")]
        unit = _Unit(_codes(" ".join(named) if named else line))
        for title, cell in zip(header or [""] * len(cells), cells):
            if "%" in title and re.fullmatch(r"-?[\d.]+(?:-[\d.]+)?", cell):
                cell += "%"
            unit.numbers += _with_changes(cell)
        units.append(unit)
    return units


_ACCEPTS = {
    "percent": ("percent", "plain"),
    "points": ("points", "plain"),
    "count": ("count", "plain"),
    "countries": ("countries", "plain"),
    "law": ("law", "plain"),
    "ordinal": ("ordinal", "plain", "count", "countries"),
    "derived": ("derived",),
    "code": ("code",),
    "plain": ("plain", "percent", "points", "count", "countries", "law", "year", "month", "week", "day"),
}


def _matches(claim: Number, given: Number, negative: bool) -> bool:
    if claim.kind == "plain" and claim.raw.isalpha() and given.kind in ("percent", "points"):
        return False  # "a rise of two" is not 2%
    if claim.kind == "date":
        if given.kind == "date":
            return all(c is None or c == g for c, g in zip(claim.value, given.value))
        # The year in "Law 4261/2014"
        return given.kind == "code" and claim.value[1:] == (None, None, None) and str(claim.value[0]) in re.split(r"\D", given.value)
    if given.kind not in _ACCEPTS.get(claim.kind, (claim.kind, "plain")):
        return False
    if claim.kind in ("derived", "code"):
        return claim.value == given.value
    # "a negative gap of 6.4" is -6.4
    return claim.value == given.value or (negative and claim.value == -given.value and given.value < 0)


def _country_groups(clause: str) -> list:
    """Countries written as one list ("Greece and Spain") as (codes, start, end)."""
    groups = []
    for code, start, end in find_countries(clause):
        if groups and re.fullmatch(r"(?:\s|,|&|\band\b|\bor\b|\bboth\b|\bthe\b)*", clause[groups[-1][2]:start]):
            groups[-1] = (groups[-1][0] | {code}, groups[-1][1], end)
        else:
            groups.append(({code}, start, end))
    return groups


_LINK_TO_COUNTRY = re.compile(
    r"[\s)]*(?:[A-Za-z()-]+\s+){0,3}?(?:for|in|by|of)\s+(?:both\s+)?(?:the\s+)?", re.IGNORECASE)


def _belongs_to(claim: Number, clause: str, groups: list) -> set:
    """The countries a number is about: "2% for Malta", otherwise the last country named before it."""
    if not groups or claim.kind == "countries" or claim.threshold:
        return set()
    if len(groups) == 1:
        return groups[0][0]
    after = [g for g in groups if g[1] >= claim.end]
    before = [g for g in groups if g[2] <= claim.start]
    if after and _LINK_TO_COUNTRY.fullmatch(clause[claim.end:after[0][1]]):
        return after[0][0]
    return before[-1][0] if before else set().union(*(g[0] for g in groups))


def check_numbers(text: str, source: str, today: Optional[date] = None) -> List[Problem]:
    """Numbers in `text` that `source` does not state, or states only for other countries."""
    today = today or date.today()
    clauses = [c.strip() for c in _CLAUSES.split(_normalize(text)) if c.strip()]
    claims = [(clause, extract_numbers(clause)) for clause in clauses]
    if not any(numbers for _, numbers in claims):
        return []
    # Every prompt states the current month and asks about the last 12 months
    units = _read_source(source) + _read_source(f"{MONTHS[today.month - 1]} {today.year}. The last 12 months.")
    by_country = len(set().union(*(u.countries for u in units))) > 1
    problems = []
    for clause, numbers in claims:
        groups = _country_groups(clause) if by_country else []
        for claim in numbers:
            negative = bool(_NEGATIVE_BEFORE.search(clause[:claim.start]) or _NEGATIVE_AFTER.match(clause, claim.end))
            stated = [u for u in units if any(_matches(claim, given, negative) for given in u.numbers)]
            wanted = _belongs_to(claim, clause, groups)
            if stated and (not wanted or any(not u.countries or u.countries & wanted for u in stated)):
                continue
            names = ", ".join(NAMES[c] for c in sorted(wanted))
            reason = f"is in the input, but not for {names}" if stated else "is not in the input"
            problems.append(Problem(claim.raw, reason, clause[:300], names))
    return problems
