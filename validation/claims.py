"""Split the frozen texts into claims and draw the sample. The rules are in PROTOCOL.md."""
import html
import json
import random
import re
from pathlib import Path

HERE = Path(__file__).resolve().parent
SEED = 20261228
SAMPLE_SIZE = {"overview": 15, "chart_comment": 25, "country_profile": 25, "institutional_description": 25}

# A full stop after these does not end a sentence
_ABBREVIATION = re.compile(r"(?:\b(?:No|Nos|Art|para|e\.g|i\.e|cf|vs|Dr|St)|\b[A-Z](?:\.[A-Z])*)\.$")


def split_sentences(text: str) -> list:
    """Sentences of one text, without HTML tags. A tag that ends a block or a line also ends a sentence."""
    text = re.sub(r"</?(?:p|li|ul|ol|br|h\d)\b[^>]*>", "\n", text)
    text = html.unescape(re.sub(r"<[^>]+>", "", text))
    sentences = []
    for block in text.split("\n"):
        current = ""
        for part in re.split(r"(?<=[.!?])\s+", " ".join(block.split())):
            current = f"{current} {part}".strip()
            if not _ABBREVIATION.search(current):
                sentences.append(current)
                current = ""
        if current:
            sentences.append(current)
    return [s for s in sentences if s]


def is_claim(sentence: str) -> bool:
    """Only headings are left out: no full stop at the end."""
    return sentence[-1] in ".!?"


def build_frame(texts: list) -> list:
    """All claims of the snapshot, in the order of the page."""
    frame = []
    for text in texts:
        sentences = split_sentences(text["text"])
        for i, sentence in enumerate(sentences):
            if is_claim(sentence):
                before = sentences[i - 1] if i else ""
                after = sentences[i + 1] if i + 1 < len(sentences) else ""
                frame.append({
                    "claim_id": f"{text['text_id']}.{i + 1}",
                    "text_type": text["text_type"],
                    "text_id": text["text_id"],
                    "where": text["where"],
                    "claim": sentence,
                    "text": " ".join(s for s in (before, f"[[ {sentence} ]]", after) if s),
                })
    return frame


def draw_sample(frame: list, sizes: dict = SAMPLE_SIZE, seed: int = SEED) -> list:
    """Simple random sample without replacement inside each text type."""
    rng = random.Random(seed)
    sample = []
    for text_type, size in sizes.items():
        group = [c for c in frame if c["text_type"] == text_type]
        chosen = {c["claim_id"] for c in rng.sample(group, min(size, len(group)))}
        sample += [c for c in group if c["claim_id"] in chosen]
    return sample


def load_texts() -> list:
    return json.loads((HERE / "snapshot" / "texts.json").read_text(encoding="utf-8"))
