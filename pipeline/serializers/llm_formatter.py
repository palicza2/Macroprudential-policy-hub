"""
LLM formatter utilities for profile data.
"""

import re

PROFILE_INSTRUCTION = (
    "Write 2 short paragraphs on {country}'s macroprudential policy: first the buffers and "
    "borrower-based measures in force, then who decides on them. Use ONLY the data below. "
    "State every rate exactly as given. A general SyRB of 0% does not mean there is no SyRB: "
    "if a sectoral SyRB is listed, name it and its rate. Do not guess why an authority acted or "
    "did not act, and do not compare with other countries. Everything under Current Status is in "
    "force today, so use the present tense. If a CCyB rate is announced, say when it starts and that it "
    "does not apply yet. Use the names of the buffers as written below."
)

MEASURE_NAMES = {"Stress T.": "stress test", "Flexibility": "flexibility quota"}


def _rate(value):
    """1.7500000000000002 -> 1.75%"""
    return f"{round(float(value or 0), 2):g}%"


def _level(item):
    """A buffer that differs between banks: 0-2%, depending on the bank."""
    low, high = item.get('rate_min'), item.get('rate') or 0
    return f"{low:g}-{_rate(high)}, depending on the bank" if low is not None and low < high else _rate(high)


def has_capital_data(status):
    """The ESRB capital files list every country they cover with a CCyB rate, also at 0%. Same rule in app.js."""
    return bool(status.get('ccyb') or status.get('osii') or (status.get('syrb') or {}).get('rate') is not None)


def syrb_facts(status):
    """One line per kind of SyRB, so a 0% general rate cannot hide a sectoral buffer."""
    syrb = status.get('syrb') or {}
    general = syrb.get('rate') or 0
    lines = [f"General SyRB: {_level(syrb)}" if general > 0 else "General SyRB: none"]
    for item in syrb.get('ssyrb') or []:
        exposure = item.get('exposure') or 'Other'
        if exposure == 'Other':
            exposure = 'other sectoral exposures'
        if exposure.endswith(' only'):
            lines.append(f"SyRB on exposures in the {exposure[:-5]}: {_level(item)}, already in force")
            continue
        # No start date: the model takes recent dates for the future ("will be in force from 2026")
        lines.append(f"Sectoral SyRB on {exposure}: {_level(item)}, already in force")
    if len(lines) == 1:
        lines.append("Sectoral SyRB: none")
    return lines


def has_profile_data(profile_data):
    """False if the model would have nothing but the country name to write about."""
    status = profile_data.get('current_status') or {}
    return any(status.values()) or bool(profile_data.get('recent_changes'))


_NO_SYRB = re.compile(
    r"\b(?:no|absence of|without|lacks?|not (?:have|activated|employ\w*|appl\w+))\b"
    r"(?:(?!\bgeneral\b)[^.;])*?(?:\bSyRBs?\b|systemic risk buffers?)",
    re.IGNORECASE,
)


def denies_active_syrb(text, status):
    """True if the text says there is no SyRB although one is in force."""
    syrb = status.get('syrb') or {}
    if not (syrb.get('rate') or syrb.get('ssyrb')):
        return False
    return any(
        _NO_SYRB.search(s) and not re.search(r"\bsectoral\b", s, re.IGNORECASE)
        for s in re.split(r"(?<=[.!?])\s+", re.sub(r"<[^>]+>", "", text or ""))
    )


def format_profile_for_llm(profile_data):
    """Format profile data as text for LLM analysis."""
    status = profile_data.get('current_status', {})
    changes = profile_data.get('recent_changes', [])
    
    text = f"Country: {profile_data.get('country', 'Unknown')}\n\n"
    text += "Current Status:\n"
    if status.get('ccyb'):
        text += f"- Countercyclical Capital Buffer (CCyB): {_rate(status['ccyb'].get('rate'))}\n"
    if has_capital_data(status):
        text += "- SyRB means Systemic Risk Buffer\n"
        text += "".join(f"- {line}\n" for line in syrb_facts(status))
    else:
        text += (
            "- Capital buffers (CCyB, SyRB, O-SII): NO DATA, because the ESRB files used here do not cover this country. "
            "Say that this page has no data on its capital buffers. Never write that it has no buffers or that none are in force\n"
        )
    if status.get('osii'):
        text += f"- Other Systemically Important Institutions (O-SII) buffer, highest rate: {_rate(status['osii'].get('rate'))}\n"
    if status.get('bbm'):
        text += f"- Borrower-based measures: {', '.join(MEASURE_NAMES.get(m, str(m)) for m in status['bbm'])}\n"
    if status.get('total_capital'):
        text += f"- Total Capital: {status['total_capital'].get('total', 0)}%\n"
    
    announced = (status.get('ccyb') or {}).get('announced') or []
    if announced:
        text += "\nAnnounced, NOT in force yet:\n"
        text += "".join(f"- CCyB of {_rate(a['rate'])} from {a['date']}\n" for a in announced)

    inst = profile_data.get('institutional_setup')
    if inst and isinstance(inst, dict):
        text += "\nInstitutional Setup:\n"
        for k, v in inst.items():
            if k.startswith('ai_') or not v:
                continue
            text += f"- {k}: {v}\n"
    else:
        text += "\nInstitutional Setup: NO DATA. Write only the first paragraph and do not say who decides.\n"
    text += "\nRecent Changes (Last 12 Months), each with the date it applies from:\n"
    for change in changes[:5]:
        date_str = change.get('date', 'N/A')
        if isinstance(date_str, str) and len(date_str) > 10:
            date_str = date_str[:10]
        text += f"- {date_str}: {change.get('type', '')} {change.get('change', '')}\n"
    
    return text
