"""Check that a quote given by the model is really in its source text."""
import re
import unicodedata

_CHARS = str.maketrans({
    **dict.fromkeys("\u2018\u2019\u201a\u2032`", "'"),
    **dict.fromkeys("\u201c\u201d\u201e\u00ab\u00bb\u2033", '"'),
    **dict.fromkeys("\u2010\u2011\u2012\u2013\u2014\u2212", "-"),
    "\u00ad": None,
})


def _normalize(text) -> str:
    # NFKC also turns the single ellipsis character into three dots
    text = unicodedata.normalize("NFKC", str(text or "")).translate(_CHARS).casefold()
    return re.sub(r"\s+(?=%)", "", " ".join(text.split()))


def quote_in_source(quote, source) -> bool:
    """
    True if `quote` is in `source`, ignoring case, spacing and the style of quotation marks and dashes.

    Parts left out with "..." may be missing, but the rest must follow in the same order.
    Whole words and numbers only: "5 times income" is not a quote from "4.5 times income".
    """
    source = _normalize(source)
    parts = [p.strip(" \"'.,;:()[]\u2022-") for p in re.split(r"\.{3,}", _normalize(quote))]
    parts = [p for p in parts if p]
    position = 0
    for part in parts:
        found = re.compile(rf"(?<!\w)(?<!\d[.,]){re.escape(part)}(?!\w)(?![.,]\d)").search(source, position)
        if not found:
            return False
        position = found.end()
    return bool(parts)
