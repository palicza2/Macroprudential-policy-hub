"""Country names and codes as they appear in the inputs and texts."""
import re

NAMES = {
    "AT": "Austria", "BE": "Belgium", "BG": "Bulgaria", "HR": "Croatia", "CY": "Cyprus", "CZ": "Czech Republic",
    "DK": "Denmark", "EE": "Estonia", "FI": "Finland", "FR": "France", "DE": "Germany", "GR": "Greece",
    "HU": "Hungary", "IS": "Iceland", "IE": "Ireland", "IT": "Italy", "LV": "Latvia", "LI": "Liechtenstein",
    "LT": "Lithuania", "LU": "Luxembourg", "MT": "Malta", "NL": "Netherlands", "NO": "Norway", "PL": "Poland",
    "PT": "Portugal", "RO": "Romania", "SK": "Slovakia", "SI": "Slovenia", "ES": "Spain", "SE": "Sweden",
    "CH": "Switzerland", "UK": "United Kingdom",
}
_CODES = {**{name: code for code, name in NAMES.items()}, **{code: code for code in NAMES},
          "GB": "UK", "EL": "GR", "Czechia": "CZ", "Slovak Republic": "SK", "Great Britain": "UK"}
_PATTERN = re.compile(r"\b(?:" + "|".join(sorted(_CODES, key=len, reverse=True)) + r")\b")


def country_name(code) -> str:
    """AT -> Austria; anything unknown is returned as it is."""
    return NAMES.get(_CODES.get(str(code).strip(), ""), str(code))


def find_countries(text: str) -> list:
    """(code, start, end) of every country named in the text. Codes count only in capitals."""
    return [(_CODES[m.group()], m.start(), m.end()) for m in _PATTERN.finditer(text)]
