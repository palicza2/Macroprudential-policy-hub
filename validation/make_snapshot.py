"""
Freeze the AI texts of the published page and the data they describe.

Everything is read from one git commit, not from the working folder:

    python validation/make_snapshot.py 1242d403c67bd896c1f0dbcf1d01106824e0b5cb

The result is committed in validation/snapshot/. Run this again only to start a new validation round.
"""
import csv
import hashlib
import io
import json
import re
import subprocess
import sys
from pathlib import Path

import pandas as pd

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
sys.path.insert(0, str(ROOT))

from utils.dataframe import ccyb_announced, ccyb_change_only_points, ccyb_in_force, is_in_force

SNAPSHOT = HERE / "snapshot"

# Texts of the page by type. The order is the order on the page.
OVERVIEW = {
    "executive_summary": "Overview",
    "ccyb_section_summary": "CCyB, top of section",
    "syrb_section_summary": "SyRB, top of section",
    "bbm_section_summary": "Borrower-based measures, top of section",
}
CHART = {
    "ccyb_diffusion_analysis": "CCyB, number of countries over time",
    "ccyb_history_analysis": "CCyB, rates over time",
    "ccyb_level_analysis": "CCyB, rates in force",
    "risk_analysis_text": "CCyB, credit gap and rate",
    "ccyb_decisions_analysis": "CCyB, latest decisions table",
    "syrb_trend_analysis": "SyRB, number of countries over time",
    "syrb_sectoral_analysis": "SyRB, rates by exposure",
    "syrb_active_analysis": "SyRB, active measures table",
    "syrb_decisions_analysis": "SyRB, latest decisions table",
    "osii_analysis": "O-SII and G-SII buffers",
    "capital_overall_analysis": "Capital overall",
    "bbm_diffusion_analysis": "Borrower-based measures, number of countries over time",
    "bbm_analysis": "Borrower-based measures, active measures",
    "bbm_decisions_analysis": "Borrower-based measures, latest decisions table",
    "ltv_analysis": "Borrower-based measures, LTV table",
}
DATA_FILES = [
    "data/processed_ccyb.parquet", "data/processed_syrb.parquet", "data/processed_bbm.parquet",
    "data/latest_osii.parquet", "data/trend_ccyb.parquet", "data/trend_syrb.parquet", "data/trend_bbm.parquet",
    "data/ltv_gold.csv", "data/institutional_setup.json", "data/gold_ccyb_decisions.parquet",
    "data/gold_syrb_active.parquet", "data/gold_syrb_decisions.parquet", "data/analyses_cache.json",
]


def git(*args) -> bytes:
    return subprocess.run(["git", *args], cwd=ROOT, check=True, capture_output=True).stdout


def page_profiles(page: str) -> dict:
    """The country profiles that the page keeps in a script tag."""
    marker = "window.countriesData = "
    return json.JSONDecoder().raw_decode(page[page.index(marker) + len(marker):])[0]


def collect_texts(page: str, analyses: dict) -> list:
    """Every AI text that a reader of the page can see, taken from the page itself."""
    texts = []

    def add(text_id, text_type, where, text):
        text = str(text or "").strip()
        # The page may hold one country under two names; count a text once
        if text and not any(t["text"] == text for t in texts):
            digest = hashlib.sha256(text.encode("utf-8")).hexdigest()
            texts.append({"text_id": text_id, "text_type": text_type, "where": where, "sha256": digest, "text": text})

    for kind, names in (("overview", OVERVIEW), ("chart_comment", CHART)):
        for name, where in names.items():
            if analyses[name] not in page:
                raise SystemExit(f"{name} is not on the page")
            add(name, kind, where, analyses[name])
    profiles = page_profiles(page)
    for country in sorted(profiles):
        slug = country.lower().replace(" ", "_")
        add(f"profile_{slug}", "country_profile", f"Country profile, {country}", profiles[country].get("ai_analysis"))
    for country in sorted(profiles):
        slug = country.lower().replace(" ", "_")
        setup = profiles[country].get("institutional_setup") or {}
        add(f"institution_{slug}", "institutional_description", f"Country profile, {country}, institutional setup",
            setup.get("ai_description"))
    return texts


def month_ends(frames: dict) -> pd.DataFrame:
    parts = []
    for name, df in frames.items():
        df = df.assign(date=pd.to_datetime(df["date"])).sort_values("date")
        last = df.groupby(df["date"].dt.strftime("%Y-%m")).last().drop(columns="date").tail(13)
        parts.append(last.rename(columns=lambda c: f"{name}: {c}"))
    return pd.concat(parts, axis=1).reset_index(names="month")


def capital_table(ccyb, syrb, osii) -> pd.DataFrame:
    """Highest rate of each buffer by country, worked out again here instead of using the pipeline's table."""
    active = syrb[(syrb["in_force"]) & (syrb["rate_numeric"] > 0)]
    out = pd.DataFrame({
        "CCyB": ccyb.set_index("iso2")["rate"],
        "O-SII or G-SII": osii.groupby("iso2")["rate_numeric"].max(),
        "SyRB": active[active["syrb_type"] == "General"].groupby("iso2")["rate_numeric"].max(),
        "sSyRB": active[active["syrb_type"] != "General"].groupby("iso2")["rate_numeric"].max(),
    }).fillna(0.0)
    out.insert(0, "CCoB", 2.5)
    out["TOTAL"] = out.sum(axis=1)
    return out.rename_axis("iso2").reset_index().sort_values(["TOTAL", "iso2"], ascending=[False, True])


def main(commit: str) -> None:
    commit = git("rev-parse", commit).decode().strip()
    raw = {name: git("show", f"{commit}:{name}") for name in ["index.html", *DATA_FILES]}
    page = raw["index.html"].decode("utf-8").replace("\r\n", "\n")
    published = git("show", "-s", "--format=%cI", commit).decode().strip()
    today = pd.Timestamp(published[:10])  # the day the texts call "today"

    def table(name):
        return pd.read_parquet(io.BytesIO(raw[f"data/{name}.parquet"]))

    ccyb, syrb, bbm, osii = (table(n) for n in ("processed_ccyb", "processed_syrb", "processed_bbm", "latest_osii"))
    syrb["in_force"], bbm["in_force"] = is_in_force(syrb["status"]), is_in_force(bbm["status"])
    in_force = ccyb_in_force(ccyb, today)
    points = ccyb_change_only_points(ccyb)
    points["before"] = points.groupby("country")["rate"].shift().fillna(0.0)

    tables = {
        "ccyb_entries": ccyb[["country", "iso2", "decision_date", "date", "rate", "status", "credit_gap"]],
        # The ten decisions of the page table, with the full text of the authority
        "ccyb_latest_decisions": ccyb.sort_values(["decision_date", "date"], ascending=False).head(10)[
            ["country", "iso2", "decision_date", "date", "rate", "status", "justification"]],
        "ccyb_in_force": in_force[["country", "iso2", "date", "rate", "credit_gap"]],
        "ccyb_changes": points[["country", "iso2", "date", "before", "rate"]],
        "ccyb_announced": ccyb_announced(ccyb, today)[["country", "iso2", "decision_date", "date", "rate"]],
        "syrb_entries": syrb[["reference", "country", "iso2", "syrb_type", "exposure_type", "rate_min", "rate_numeric",
                              "date", "rate_seen", "status", "in_force", "replaced_rate", "wider_scope", "description"]],
        "bbm_entries": bbm[["Reference of measure", "country", "iso2", "measure_type", "date", "status", "in_force",
                            "active_status", "revocation_date", "Intermediate Objective", "description"]],
        "osii_banks": osii[["country", "iso2", "bank_name", "buffer_type", "rate_numeric", "osii_rate", "gsii_rate",
                            "status"]],
        "capital_overall": capital_table(in_force, syrb, osii),
        "month_end_counts": month_ends({n: table(f"trend_{n}") for n in ("ccyb", "syrb", "bbm")}),
        "ltv_table": pd.read_csv(io.BytesIO(raw["data/ltv_gold.csv"])),
        # Tables of the page. The columns JUSTIFICATION and DETAILS were written by the Gemini model.
        "page_ccyb_decisions": table("gold_ccyb_decisions"),
        "page_syrb_active": table("gold_syrb_active"),
        "page_syrb_decisions": table("gold_syrb_decisions"),
    }
    (SNAPSHOT / "data").mkdir(parents=True, exist_ok=True)
    for name, df in tables.items():
        df.to_csv(SNAPSHOT / "data" / f"{name}.csv", index=False, encoding="utf-8", lineterminator="\n",
                  date_format="%Y-%m-%d", quoting=csv.QUOTE_MINIMAL)
    setup = json.loads(raw["data/institutional_setup.json"])
    texts = collect_texts(page, json.loads(raw["data/analyses_cache.json"]))

    def save(path, value):
        path.write_text(json.dumps(value, ensure_ascii=False, indent=1) + "\n", encoding="utf-8", newline="\n")

    save(SNAPSHOT / "data" / "institutional_setup.json", setup)
    save(SNAPSHOT / "texts.json", texts)
    files = sorted(p for p in SNAPSHOT.rglob("*") if p.is_file() and p.name != "manifest.json")
    model = re.search(r'"model_name":\s*"([^"]+)"', git("show", f"{commit}:config.py").decode("utf-8"))
    save(SNAPSHOT / "manifest.json", {
        "page": "https://map-hub.paliczek.hu",
        "commit": commit,
        "published": published,
        "reference_date": f"{today:%Y-%m-%d}",
        "text_model": model.group(1) if model else None,
        "texts": len(texts),
        "source_files_sha256": {name: hashlib.sha256(data).hexdigest() for name, data in raw.items()},
        "snapshot_files_sha256": {
            p.relative_to(SNAPSHOT).as_posix(): hashlib.sha256(p.read_bytes()).hexdigest() for p in files
        },
    })
    print(f"{len(texts)} texts from {commit[:7]} saved in {SNAPSHOT}")


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit(__doc__)
    main(sys.argv[1])
