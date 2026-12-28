"""Has a text written again when its numbers are not in its input, and keeps a record for the log and the run report."""
from __future__ import annotations

import logging
from typing import Any, Callable, Dict, List

from utils.number_check import Problem, check_numbers

logger = logging.getLogger(__name__)

RETRIES = 2


def correction_note(problems: List[Problem]) -> str:
    listed = "\n".join(f"- {p}" for p in problems)
    return (
        "\n\nCORRECTION: an earlier version of your text had numbers that the input does not support:\n"
        f"{listed}\nWrite the whole text again without these errors. Copy every number and date from the input, for the "
        "same country as there. Do not count, add or compare figures yourself. Do not mention this correction."
    )


class NumberGuard:
    """One per build. `entries` lists every text that had a wrong number at least once."""

    def __init__(self):
        self.checked = 0
        self.entries: List[Dict[str, Any]] = []
        self.sources: Dict[str, str] = {}

    def write(self, text_id: str, source: str, ask: Callable[[str], str], *, required: bool, country: str = "") -> str:
        """
        Return a text whose numbers are all in `source`. `ask` gets a note to add to the prompt.

        If the model keeps a wrong number, a required text is marked as blocking (see `check_ai_numbers` in
        pipeline/quality_gate.py) and any other text is dropped.
        """
        text = ask("")
        self.checked += 1
        self.sources[text_id] = source
        first = problems = check_numbers(text, source)
        for _ in range(RETRIES):
            if not problems:
                break
            for problem in problems:
                logger.warning("Wrong number in %s, writing it again: %s", text_id, problem)
            text = ask(correction_note(problems))
            problems = check_numbers(text, source)
        if first and not problems:
            self.record(text_id, "corrected", first, country)
        elif problems:
            self.record(text_id, "blocking" if required else "dropped", problems, country)
            return text if required else ""
        return text

    def record(self, text_id: str, outcome: str, problems: List[Problem], country: str = "") -> None:
        for p in problems:
            if outcome != "corrected":
                logger.error("Number check, text %s %s: %s", text_id, outcome, p)
            self.entries.append({
                "text": text_id, "outcome": outcome, "number": p.number, "reason": p.reason,
                "country": p.country or country, "sentence": p.sentence,
            })

    def usable(self, text_id: str, text: str, source: str, country: str = "") -> bool:
        """For texts that have a fallback, so that asking again is not worth it."""
        self.checked += 1
        problems = check_numbers(text, source)
        if problems:
            self.record(text_id, "dropped", problems, country)
        return not problems

    def blocking(self) -> List[Dict[str, Any]]:
        return [e for e in self.entries if e["outcome"] == "blocking"]

    def report(self) -> Dict[str, Any]:
        return {"checked": self.checked, "problems": self.entries}
