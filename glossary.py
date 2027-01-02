"""Short definitions of the terms used in the tables. Shown on the About page and as tooltips on table headers."""
from __future__ import annotations

import html
import re
from typing import List, Tuple

# Abbreviation, full name, definition
GLOSSARY: List[Tuple[str, str, str]] = [
    ("CCoB", "Capital conservation buffer", "A fixed buffer of 2.5% that every bank holds above its minimum capital."),
    ("CCyB", "Countercyclical capital buffer", "A buffer that authorities raise when lending grows fast and lower in bad times, so that banks can keep lending. Each country sets the rate for loans made there."),
    ("SyRB", "Systemic risk buffer", "A buffer against long-term risks to the financial system that the other buffers do not cover. The general one applies to all exposures."),
    ("sSyRB", "Sectoral systemic risk buffer", "A systemic risk buffer that applies to one kind of exposure only, for example loans secured by homes."),
    ("G-SII", "Global systemically important institution", "A bank so large that its failure would hurt the world economy. It holds an extra buffer."),
    ("O-SII", "Other systemically important institution", "A bank that matters for the economy of one country or the EU. It holds an extra buffer."),
    ("Credit gap", "Credit-to-GDP gap", "How far lending, as a share of GDP, is above or below its long-term trend, in percentage points. A large positive gap can signal too much lending."),
    ("LTV", "Loan-to-value ratio", "The loan as a share of the value of the home. A limit of 80% means the buyer needs 20% of their own money."),
    ("DSTI", "Debt-service-to-income ratio", "The monthly debt payments as a share of income."),
    ("DTI", "Debt-to-income ratio", "All debts of the borrower compared with yearly income."),
    ("LTI", "Loan-to-income ratio", "The loan compared with yearly income."),
    ("Maturity", "Maturity limit", "The longest time over which a loan may be repaid."),
    ("Flex.", "Flexibility quota", "The share of new loans that a bank may give above a limit."),
    ("FTB", "First-time buyers", "People who buy their first home. Limits for them are often less strict."),
    ("SSB", "Second and subsequent buyers", "People who have owned a home before."),
    ("OOO", "Owner-occupiers", "People who live in the home they buy."),
    ("BTL", "Buy-to-let", "Homes bought to rent out."),
    ("Reciprocation", "Reciprocation", "When a country sets a measure, others can apply it to their own banks' loans in that country, so that all lenders there follow the same rule."),
    ("LEI", "Legal entity identifier", "A 20-character code that identifies a company worldwide."),
]

# Other spellings in the headers
_ALIASES = {"OSII": "O-SII", "GSII": "G-SII"}
_ENTRIES = {term: f"{name}: {text}" for term, name, text in GLOSSARY}
_TERM = re.compile(
    r"(?<![\w-])(" + "|".join(re.escape(t) for t in sorted([*_ENTRIES, *_ALIASES], key=len, reverse=True)) + r")(?!\w)")


def link_headers(table_html: str, target: str = "#glossary") -> str:
    """Link each table header that holds a glossary term to the glossary, with the definitions as its tooltip."""
    def link(match):
        opening, text, closing = match.groups()
        terms = dict.fromkeys(_ALIASES.get(t, t) for t in _TERM.findall(html.unescape(text)))
        if not terms:
            return match.group()
        tip = html.escape("\n".join(_ENTRIES[t] for t in terms))
        return f'{opening}<a class="term" href="{target}" target="_top" title="{tip}">{text}</a>{closing}'
    return re.sub(r"(<th\b[^>]*>)([^<]+)(</th>)", link, table_html or "")
