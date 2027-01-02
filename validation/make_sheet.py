"""
Build the labelling sheet: the drawn claims, the source data for each, and the proposals of an AI model.

    python validation/make_sheet.py

It never overwrites a sheet that already has final labels.
"""
import csv
import json
import re
from pathlib import Path

from claims import build_frame, draw_sample, load_texts
from results import AI, FINAL, SHEET, read_sheet

HERE = Path(__file__).resolve().parent
DATA = HERE / "snapshot" / "data"
MAX_CELL = 900
SHORT = {"Reference of measure": "reference", "Intermediate Objective": "objective", "bbm: n_countries": "countries"}
ORDER = ("1 unclear", "2 proposed error", "3 proposed supported")
COLUMNS = ["no", "check_order", "claim_id", "where", "claim", "source_data", *FINAL, *AI, "text"]


def load_table(name: str) -> list:
    if name == "institutional_setup":
        setup = json.loads((DATA / f"{name}.json").read_text(encoding="utf-8"))
        return [{"iso2": iso2, **{k: "; ".join(v) if isinstance(v, list) else v for k, v in row.items()}}
                for iso2, row in setup.items()]
    with open(DATA / f"{name}.csv", encoding="utf-8", newline="") as f:
        return list(csv.DictReader(f))


def _matches(value: str, op: str, wanted: str) -> bool:
    if op == "=":
        return value == wanted
    try:
        left, right = float(value), float(wanted)
    except ValueError:
        left, right = value, wanted  # dates as text, year first
    return bool(value) and (left >= right if op == ">=" else left <= right)


def source_rows(reference: str) -> str:
    """
    Rows of the snapshot for a reference such as `ccyb_changes?iso2=PL&date>=2026-01-01:date,rate`.

    The sheet shows the rows as they are in the snapshot, so the AI model cannot misquote them.
    """
    match = re.fullmatch(r"(\w+)(?:\?(.*?))?(?::(?! )(.*))?", reference)
    name, query, columns = match.groups()
    filters = [re.fullmatch(r"(.+?)(>=|<=|=)(.*)", part).groups() for part in (query or "").split("&") if part]
    table = load_table(name)
    rows = [r for r in table if all(_matches(r[column], op, wanted) for column, op, wanted in filters)]
    shown = columns.split(",") if columns else list(table[0])
    lines = []
    for row in rows:
        cells = (f"{SHORT.get(c, c)}: {' '.join(row[c].split())}" for c in shown if row[c])
        lines.append("- " + "; ".join(c if len(c) <= MAX_CELL else c[:MAX_CELL] + " [cut]" for c in cells))
    condition = f" ({query.replace('&', ', ')})" if query else ""
    return "\n".join([f"{name}{condition}", *(lines or ["- no such row"])])


def build_rows() -> list:
    proposals = json.loads((HERE / "ai_proposals.json").read_text(encoding="utf-8"))["proposals"]
    rows = []
    for claim in draw_sample(build_frame(load_texts())):
        proposal = proposals[claim["claim_id"]]
        order = 0 if proposal["unclear"] else 2 if proposal["label"] == "supported" else 1
        rows.append({
            **{c: claim.get(c, "") for c in COLUMNS},
            "check_order": ORDER[order],
            "source_data": "\n".join(source_rows(reference) for reference in proposal["evidence"]),
            **dict(zip(AI, (proposal["label"], proposal["severity"], proposal["error_type"], proposal["reason"]))),
        })
    rows.sort(key=lambda r: r["check_order"])  # stable, page order inside each group
    return [{**row, "no": i} for i, row in enumerate(rows, 1)]


def main() -> None:
    if SHEET.exists() and any(row[c] for row in read_sheet() for c in FINAL):
        raise SystemExit("The sheet already has final labels; it was not changed.")
    # Semicolons and a byte order mark, so Excel opens it in columns with a Central European setting
    with open(SHEET, "w", encoding="utf-8-sig", newline="") as f:
        writer = csv.DictWriter(f, COLUMNS, delimiter=";", lineterminator="\r\n")
        writer.writeheader()
        writer.writerows(build_rows())
    print(f"Saved {SHEET}")


if __name__ == "__main__":
    main()
