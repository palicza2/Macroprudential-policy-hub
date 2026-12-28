"""
Run the automatic checks of the pipeline on the sampled claims and save what they flag.

    python validation/run_checks.py

`results.py` compares the flags with the labels. A new check needs one more entry in CHECKS. Needs the packages of the
project. No model is called.
"""
import json
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
sys.path.insert(0, str(ROOT))

from claims import build_frame, draw_sample, load_texts
from make_sheet import load_table
from pipeline.serializers.llm_formatter import denies_active_syrb


def syrb_status(country: str) -> dict:
    """Buffers in force above zero, in the form the check expects."""
    rows = [r for r in load_table("syrb_entries")
            if r["country"].lower() == country and r["in_force"] == "True" and float(r["rate_numeric"]) > 0]
    general = [float(r["rate_numeric"]) for r in rows if r["syrb_type"] == "General"]
    return {"syrb": {"rate": max(general, default=0.0), "ssyrb": [r for r in rows if r["syrb_type"] != "General"]}}


def denies_buffer(claim: dict) -> bool:
    country = claim["text_id"].removeprefix("profile_").replace("_", " ")
    return denies_active_syrb(claim["claim"], syrb_status(country))


# name: (file with the check, text types it covers in the build, function that flags a claim)
CHECKS = {
    "Denied systemic risk buffer": ("pipeline/serializers/llm_formatter.py", ("country_profile",), denies_buffer),
    # Works on quotes for extracted LTV, DTI and LTI values. No text in this sample has such a quote.
    "Quote is in the source": ("utils/evidence.py", (), None),
}


def main() -> None:
    sample = draw_sample(build_frame(load_texts()))
    out = {}
    for name, (path, types, flags) in CHECKS.items():
        covered = [c for c in sample if c["text_type"] in types]
        version = subprocess.run(["git", "log", "-1", "--format=%h", "--", path], cwd=ROOT, check=True,
                                 capture_output=True, text=True).stdout.strip()
        out[name] = {"code": f"{path} at {version}", "covered": [c["claim_id"] for c in covered],
                     "flagged": [c["claim_id"] for c in covered if flags(c)]}
        print(f"{name}: covers {len(covered)} claims, flags {len(out[name]['flagged'])}")
    text = json.dumps(out, ensure_ascii=False, indent=1) + "\n"
    (HERE / "check_flags.json").write_text(text, encoding="utf-8", newline="\n")


if __name__ == "__main__":
    main()
