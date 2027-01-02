"""
Work out the results from the labelling sheet and the snapshot, and write REPORT.md.

    python validation/results.py                 final results; stops while a final label is missing
    python validation/results.py --provisional   the same tables from the AI proposals, marked as provisional

The measures are defined in PROTOCOL.md.
"""
import csv
import hashlib
import io
import json
import math
import re
import sys
from collections import Counter
from pathlib import Path

from claims import build_frame, draw_sample, load_texts

HERE = Path(__file__).resolve().parent
SHEET = HERE / "labelling_sheet.csv"
FINAL = ("final_label", "final_severity", "final_error_type", "owner_note")
AI = ("ai_proposed_label", "ai_proposed_severity", "ai_proposed_error_type", "ai_reason")
LABELS = ("supported", "contradicted", "not verifiable")
SEVERITIES = ("high", "medium", "low")
ERROR_TYPES = ("number", "date", "country or institution", "comparison or count", "status", "reason", "added fact",
               "wording")
TYPE_NAMES = {
    "overview": "Overview summaries",
    "chart_comment": "Comments on charts and tables",
    "country_profile": "Country profiles",
    "institutional_description": "Institutional descriptions",
}
Z = 1.959964


class SheetError(ValueError):
    """The sheet does not fit the snapshot, or a label is not allowed."""


class LabelsMissing(SheetError):
    """Final results were asked for before all final labels were filled in."""


# --- Reading and checking ---

def read_sheet(path: Path = None) -> list:
    """Rows of the sheet. Excel may have saved it with another separator or in the Windows code page."""
    raw = (path or SHEET).read_bytes()
    try:
        text = raw.decode("utf-8-sig")
    except UnicodeDecodeError:
        text = raw.decode("cp1250")
    header = text.split("\n", 1)[0]
    delimiter = max(";,\t", key=header.count)
    return list(csv.DictReader(io.StringIO(text, newline=""), delimiter=delimiter))


def full_word(value: str, allowed: tuple) -> str:
    """`c` or `Contradicted` -> `contradicted`. An unknown value is returned as it is."""
    value = " ".join(str(value or "").lower().split())
    hits = [a for a in allowed if value and a.startswith(value)]
    return value if value in allowed else hits[0] if len(hits) == 1 else value


def _letters(text: str) -> str:
    """For comparing texts: accents can be lost when Excel saves the file."""
    return re.sub(r"[^A-Za-z0-9.%-]", "", text)


def check_sheet(rows: list, sample: list) -> None:
    """Every drawn claim is there once and unchanged, and no other claim."""
    claims = {c["claim_id"]: c for c in sample}
    ids = [r["claim_id"] for r in rows]
    if sorted(ids) != sorted(claims):
        wrong = sorted(set(ids) ^ set(claims)) or [i for i, n in Counter(ids).items() if n > 1]
        raise SheetError(f"The sheet does not hold exactly the drawn claims: {', '.join(wrong[:5])}")
    changed = [r["claim_id"] for r in rows if _letters(r["claim"]) != _letters(claims[r["claim_id"]]["claim"])]
    if changed:
        raise SheetError(f"Claims were changed after the draw: {', '.join(changed[:5])}")


def check_snapshot() -> dict:
    manifest = json.loads((HERE / "snapshot" / "manifest.json").read_text(encoding="utf-8"))
    for name, digest in manifest["snapshot_files_sha256"].items():
        if hashlib.sha256((HERE / "snapshot" / name).read_bytes()).hexdigest() != digest:
            raise SheetError(f"snapshot/{name} was changed after it was frozen")
    return manifest


def load_checks() -> dict:
    return json.loads((HERE / "check_flags.json").read_text(encoding="utf-8"))


def judgements(rows: list, sample: list, columns: tuple) -> list:
    """One label per claim from the final or the AI columns, in full words and checked."""
    types = {c["claim_id"]: c["text_type"] for c in sample}
    out = []
    for row in rows:
        label, severity, error, note = (row[c] for c in columns)
        item = {
            "claim_id": row["claim_id"], "text_type": types[row["claim_id"]], "claim": row["claim"],
            "label": full_word(label, LABELS), "severity": full_word(severity, SEVERITIES),
            "error_type": full_word(error, ERROR_TYPES), "note": " ".join(str(note or "").split()),
        }
        if item["label"] not in LABELS:
            raise SheetError(f"{item['claim_id']}: the label '{label}' is not allowed")
        if item["label"] == "supported":
            item["severity"] = item["error_type"] = ""
        elif item["severity"] not in SEVERITIES or item["error_type"] not in ERROR_TYPES:
            raise SheetError(f"{item['claim_id']}: '{item['label']}' needs a severity and an error type")
        out.append(item)
    return out


def final_judgements(rows: list, sample: list) -> list:
    missing = [r["claim_id"] for r in rows if not str(r["final_label"] or "").strip()]
    if missing:
        raise LabelsMissing(
            f"{len(missing)} of {len(rows)} final labels are missing, so there are no final results. "
            f"First missing: {', '.join(missing[:3])}")
    items = judgements(rows, sample, FINAL)
    for item, row in zip(items, rows):
        # The owner agreed and wrote no note: keep the reason of the AI model, marked as such
        if not item["note"] and item["label"] == full_word(row["ai_proposed_label"], LABELS):
            item["note"] = f"{row['ai_reason']} (wording by the AI model)"
    return items


# --- Statistics ---

def wilson(share: float, n: float) -> tuple:
    """95% Wilson interval. It stays inside 0-1 and is not empty when no error was found."""
    centre = (share + Z * Z / (2 * n)) / (1 + Z * Z / n)
    half = Z / (1 + Z * Z / n) * math.sqrt(share * (1 - share) / n + Z * Z / (4 * n * n))
    return max(0.0, centre - half), min(1.0, centre + half)


def share_by_type(items: list, frame_sizes: dict, hit) -> dict:
    """Share of claims for which `hit` is true: by text type, and overall weighted by the size of each type."""
    out, overall, square_sum = {}, 0.0, 0.0
    total = sum(frame_sizes.values())
    for text_type, size in frame_sizes.items():
        group = [i for i in items if i["text_type"] == text_type]
        hits = sum(1 for i in group if hit(i))
        share = hits / len(group)
        out[text_type] = {"hits": hits, "n": len(group), "share": share, "interval": wilson(share, len(group))}
        overall += share * size / total
        square_sum += len(group) * (size / len(group)) ** 2
    effective = total ** 2 / square_sum
    out["overall"] = {"hits": sum(o["hits"] for o in out.values()), "n": len(items), "share": overall,
                      "interval": wilson(overall, effective), "effective_n": effective}
    return out


def agreement(proposed: list, final: list) -> dict:
    """How often the owner kept the label of the AI model, and Cohen's kappa."""
    pairs = list(zip((p["label"] for p in proposed), (f["label"] for f in final)))
    n = len(pairs)
    same = sum(a == b for a, b in pairs) / n
    first, second = Counter(a for a, _ in pairs), Counter(b for _, b in pairs)
    chance = sum(first[label] * second[label] for label in LABELS) / n ** 2
    return {"n": n, "same": same, "kappa": None if chance == 1 else (same - chance) / (1 - chance),
            "changed": [(f["claim_id"], a, b) for f, (a, b) in zip(final, pairs) if a != b]}


def check_performance(items: list, checks: dict) -> list:
    """For each check: claims covered, contradicted claims caught, and other claims flagged by mistake."""
    wrong = {i["claim_id"] for i in items if i["label"] == "contradicted"}
    others = {i["claim_id"] for i in items} - wrong
    return [{"name": name, "covered": len(check["covered"]), "caught": len(wrong & set(check["flagged"])),
             "wrong": len(wrong), "false_alarms": len(others & set(check["flagged"])), "others": len(others)}
            for name, check in checks.items()]


def overall_judgement(contradicted: dict, high: dict) -> str:
    upper = contradicted["overall"]["interval"][1]
    if upper >= 0.20:
        return "Not acceptable"
    return "Acceptable" if upper < 0.10 and high["overall"]["hits"] == 0 else "Acceptable with limits"


# --- Report ---

def percent(value: float) -> str:
    return f"{100 * value:.1f}%"


def with_interval(result: dict) -> str:
    low, high = result["interval"]
    return f"{percent(result['share'])} ({percent(low)} to {percent(high)})"


def table(header: list, rows: list) -> str:
    lines = [header, ["---"] * len(header), *rows]
    return "\n".join("| " + " | ".join(str(c).replace("|", "/") for c in line) + " |" for line in lines)


def fill_report(items: list, proposed: list, frame: list, manifest: dict, provisional: bool) -> str:
    sizes = {t: sum(c["text_type"] == t for c in frame) for t in TYPE_NAMES}
    by_label = {label: share_by_type(items, sizes, lambda i, label=label: i["label"] == label) for label in LABELS}
    high = share_by_type(items, sizes, lambda i: i["label"] == "contradicted" and i["severity"] == "high")
    names = {**TYPE_NAMES, "overall": "**All, weighted**"}
    errors = sorted((i for i in items if i["label"] != "supported"),
                    key=lambda i: (LABELS.index(i["label"]), SEVERITIES.index(i["severity"])))
    counts = Counter((i["error_type"], i["severity"]) for i in errors)
    contradicted = by_label["contradicted"]["overall"]
    weakest = max(TYPE_NAMES, key=lambda t: by_label["contradicted"][t]["share"])
    worst = by_label["contradicted"][weakest]

    if provisional:
        status = ("> **PROVISIONAL.** All figures below come from labels proposed by an AI model (Claude Opus 5.6). "
                  "No person has checked them. An AI proposal is not validation, so do not quote these figures as "
                  "results.")
        agreement_text = "Not known yet. It needs the final labels of the owner."
    else:
        status = "Final figures. They come from the labels given by hand by the project owner."
        kept = agreement(proposed, items)
        kappa = "not defined" if kept["kappa"] is None else f"{kept['kappa']:.2f}"
        agreement_text = (f"The owner kept {percent(kept['same'])} of the {kept['n']} labels proposed by the AI model "
                          f"(Cohen's kappa: {kappa}).")
        if kept["changed"]:
            agreement_text += "\n\n" + table(["Claim", "Proposed", "Final"], kept["changed"])
    values = {
        "status": status,
        "summary": (
            f"{'Provisional: ' if provisional else ''}{contradicted['hits']} of {len(items)} sampled claims contradict "
            f"the data and {by_label['not verifiable']['overall']['hits']} cannot be checked. Weighted to all "
            f"{len(frame)} claims, {percent(contradicted['share'])} are contradicted (95% interval "
            f"{percent(contradicted['interval'][0])} to {percent(contradicted['interval'][1])}). "
            f"{high['overall']['hits']} errors have high severity."),
        "weakest": (f"The highest contradicted share is in {TYPE_NAMES[weakest].lower()}: {worst['hits']} of "
                    f"{worst['n']}." if worst["hits"] else "No text type has a contradicted claim in the sample."),
        "judgement": f"{'If the proposals were confirmed: ' if provisional else ''}"
                     f"**{overall_judgement(by_label['contradicted'], high)}**",
        "shares": table(
            ["Text type", "Claims checked", "Supported", "Contradicted", "Not verifiable"],
            [[names[t], by_label["supported"][t]["n"], *(with_interval(by_label[x][t]) for x in LABELS)]
             for t in names]),
        "high": with_interval(high["overall"]),
        "effective_n": f"{contradicted['effective_n']:.0f}",
        "types": table(["Error type", *(s.capitalize() for s in SEVERITIES), "All"],
                       [[e, *(counts[e, s] for s in SEVERITIES), sum(counts[e, s] for s in SEVERITIES)]
                        for e in ERROR_TYPES if any(counts[e, s] for s in SEVERITIES)]) if errors else "No errors.",
        "errors": table(["Claim", "What the text says", "Label", "Severity", "Type", "Why"],
                        [[f"`{i['claim_id']}`", i["claim"], i["label"], i["severity"], i["error_type"], i["note"]]
                         for i in errors]) if errors else "No errors.",
        "agreement": agreement_text,
        "checks": table(
            ["Check", "Claims covered", "Contradicted claims caught", "Other claims flagged by mistake"],
            [[c["name"], c["covered"], f"{c['caught']} of {c['wrong']}", f"{c['false_alarms']} of {c['others']}"]
             for c in check_performance(items, load_checks())]),
        "commit": manifest["commit"][:7],
        "published": manifest["published"][:10],
        "text_model": manifest["text_model"],
    }
    template = (HERE / "report_template.md").read_text(encoding="utf-8")
    unknown = set(re.findall(r"{{(\w+)}}", template)) - set(values)
    if unknown:
        raise SheetError(f"The report template has unknown places: {', '.join(sorted(unknown))}")
    return re.sub(r"{{(\w+)}}", lambda m: values[m.group(1)], template)


def main(args: list) -> None:
    provisional = "--provisional" in args
    try:
        manifest = check_snapshot()
        frame = build_frame(load_texts())
        sample, rows = draw_sample(frame), read_sheet()
        check_sheet(rows, sample)
        proposed = judgements(rows, sample, AI)
        items = proposed if provisional else final_judgements(rows, sample)
        if provisional and all(str(r["final_label"] or "").strip() for r in rows):
            raise SheetError("All final labels are filled in. Run without --provisional.")
        report = fill_report(items, proposed, frame, manifest, provisional)
    except SheetError as error:
        raise SystemExit(f"Stopped: {error}")
    (HERE / "REPORT.md").write_text(report, encoding="utf-8", newline="\n")
    print(f"Saved {HERE / 'REPORT.md'} ({'provisional' if provisional else 'final'})")


if __name__ == "__main__":
    main(sys.argv[1:])
