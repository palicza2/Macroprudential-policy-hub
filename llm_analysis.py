import base64
import json
import logging
import os
import re
from typing import Dict, Any, Optional
import pandas as pd
from langchain_google_genai import ChatGoogleGenerativeAI
from langchain_core.messages import HumanMessage
from langchain_core.output_parsers import StrOutputParser
from dotenv import load_dotenv
from config import LLM_CONFIG
from prompts import SYSTEM_CONTEXT_LAST_12M
from ccyb import ccyb_changes_text, ccyb_gap_groups, ccyb_level_groups
from syrb import bbm_changes_text, syrb_changes_text, start_dates
from llm_tasks import NO_DATA, build_chart_tasks, build_section_tasks, build_global_task, build_osii_analysis_task
from llm_runner import run_tasks, run_task
from knowledge_graph import KnowledgeGraphRAG
from llm.cache import LLMCache
from llm.number_guard import NumberGuard
from utils.dataframe import ccyb_in_force
from utils.countries import country_name
from utils.evidence import quote_in_source
from utils.number_check import check_numbers
from utils.json_parser import safe_json_loads_list, safe_json_loads_dict

load_dotenv()
logger = logging.getLogger(__name__)

# Initialize cache instance
_cache = LLMCache()

def get_base64(path):
    if not path or not path.exists(): return None
    return base64.b64encode(path.read_bytes()).decode('utf-8')

def df_to_string(df):
    """The whole table: a cut would make the model describe the first countries as if they were all."""
    if df is None or df.empty: return NO_DATA
    return df.to_markdown(index=False)

def month_end_facts(df, months=13):
    """
    Count at both ends of the period and every month it changed, worked out here so the model cannot misread a table.

    A month that is not over yet is given as its latest day, next to the last `months` full months.
    """
    if df is None or df.empty or "date" not in df.columns: return ""
    df = df.assign(date=pd.to_datetime(df["date"])).sort_values("date")
    latest = df["date"].iloc[-1]
    running = not latest.is_month_end
    df = df.groupby(df["date"].dt.strftime("%Y-%m")).last().drop(columns="date").tail(months + running).astype(int)
    end = f"on {latest:%Y-%m-%d}" if running else f"at the end of {df.index[-1]}"
    lines = []
    for name, counts in df.items():
        first, last = counts.iloc[0], counts.iloc[-1]
        trend = "rose" if last > first else "fell" if last < first else "is the same at both ends"
        changes = [
            f"{month} from {before} to {after}"
            for month, before, after in zip(counts.index[1:], counts.iloc[:-1], counts.iloc[1:]) if before != after
        ]
        lines.append(
            f"{name}: {first} countries at the end of {counts.index[0]}, {last} {end} ({trend}). "
            f"Months in which the count changed: {'; '.join(changes) or 'none'}."
        )
    return "\n".join(lines)

def capital_facts(df):
    """Each country's total with all of its parts, highest first."""
    if df is None or df.empty: return ""
    parts = ["CCoB", "CCyB", "GSII/O-SII", "SyRB"]
    return "\n".join(
        f"{row['ISO2']}: TOTAL {row['TOTAL']:g}% = " + " + ".join(f"{p} {row[p]:g}%" for p in parts if row[p] > 0)
        + (f"; not in the total: sSyRB {row['sSyRB']:g}% on some exposures" if row["sSyRB"] > 0 else "")
        for _, row in df.sort_values("TOTAL", ascending=False).iterrows()
    )

def _plain_rate(text):
    """2.00% -> 2%"""
    number = pd.to_numeric(str(text).rstrip("%"), errors="coerce")
    return "" if pd.isna(number) else f"{number:g}%"

def ccyb_decision_facts(df, ccyb_df=None, today=None):
    """
    One sentence per CCyB decision, with the counts worked out here.

    From a table with several date columns the model wrote the decision date as the day a rate was implemented.
    """
    if df is None or df.empty: return NO_DATA
    today = pd.Timestamp(today) if today is not None else pd.Timestamp.now().normalize()
    df = df.assign(_start=pd.to_datetime(df["IMPLEMENTATION"], errors="coerce")).dropna(subset=["_start"])
    df = df.sort_values("_start", kind="stable")

    def sentence(row, applies):
        new, old = _plain_rate(row.get("NEW_RATE")), _plain_rate(row.get("PREVIOUS_RATE"))
        change = pd.to_numeric(str(row.get("CHANGE")).rstrip("%"), errors="coerce")
        if pd.isna(change) or not old:
            what = f"a CCyB rate of {new}"
        elif change == 0:
            what = f"an unchanged CCyB rate of {new}"
        else:
            verb = "an increase" if change > 0 else "a cut"
            what = f"{verb} of the CCyB rate from {old} to {new} ({abs(change):g} percentage points)"
        text = f"{country_name(row['COUNTRY'])}: {what}"
        decided = pd.to_datetime(row.get("ANNOUNCEMENT"), errors="coerce")
        if pd.notna(decided):
            text += f", decided on {decided:%Y-%m-%d}"
        text += (f", applies since {row['_start']:%Y-%m-%d} and is in force today" if applies
                 else f", applies only from {row['_start']:%Y-%m-%d} and is NOT in force today")
        reasons = row.get("JUSTIFICATION")
        reasons = reasons.strip() if isinstance(reasons, str) else ""
        return text + (f". Reasons given: {reasons}." if reasons else ". No reasons given.")

    def group(rows, applies, title):
        # Named one by one: "5 decisions by 4 countries" alone was read as five countries
        steps = rows.groupby("COUNTRY", sort=False).size()
        named = ", ".join(country_name(c) + (f" ({n} steps)" if n > 1 else "") for c, n in steps.items())
        head = f"{title}: {len(steps)} {'country' if len(steps) == 1 else 'countries'}: {named or 'none'}"
        return "\n".join([head] + [f"- {sentence(row, applies)}" for _, row in rows.iterrows()])

    later = df["_start"] > today
    rates = ccyb_in_force(ccyb_df, today)
    # Without the total the model took the countries listed here for all countries with a CCyB
    total = "" if rates.empty else f" In total {(rates['rate'] > 0).sum()} of {len(rates)} countries have a CCyB above 0% in force today."
    return (
        f"These are only the latest {len(df)} CCyB decisions, in the order in which the rates start to apply, "
        f"not all countries with a CCyB.{total}\n"
        + group(df[~later], True, "RATE CHANGED BY A RECENT DECISION, IN FORCE TODAY") + "\n"
        + group(df[later], False, "ANNOUNCED, NOT IN FORCE TODAY")
    )

BBM_COLUMNS = {
    "country": "country", "iso2": "country", "measure_type": "measure", "type": "measure",
    "status": "status", "date": "applies from", "description": "details", "details": "details",
}

def bbm_table(df):
    """Borrower-based measures with the start date as the only date: the full table also holds the decision date."""
    if df is None or df.empty: return NO_DATA
    table = {}
    for column in df.columns:
        name = BBM_COLUMNS.get(str(column).lower())
        if name and name not in table:
            table[name] = df[column]
    table = pd.DataFrame(table)
    if "applies from" in table:
        table["applies from"] = pd.to_datetime(table["applies from"], errors="coerce").dt.strftime("%Y-%m-%d")
    # A line break inside a cell would cut the row in two
    return df_to_string(table.map(lambda v: " ".join(v.split()) if isinstance(v, str) else v))

def bbm_type_facts(df):
    """Which countries have which type of borrower-based measure in force, counted here."""
    if df is None or df.empty: return NO_DATA
    names = {"DTI": "Debt-to-income (DTI)"}
    pairs = df[["country", "measure_type"]].dropna().drop_duplicates()
    pairs = pairs.assign(measure_type=pairs["measure_type"].replace(names)).sort_values(["country", "measure_type"])
    by_type = sorted(pairs.groupby("measure_type")["country"], key=lambda g: (-len(g[1]), g[0]))
    by_country = sorted(pairs.groupby("country")["measure_type"], key=lambda g: (-len(g[1]), g[0]))
    lines = [f"{pairs['country'].nunique()} countries have at least one measure in force.", "COUNTRIES BY TYPE OF MEASURE"]
    lines += [f"{name}: {len(found)} {'country' if len(found) == 1 else 'countries'}: {', '.join(found)}" for name, found in by_type]
    lines += ["TYPES OF MEASURE BY COUNTRY"]
    lines += [f"{name}: {len(found)} {'type' if len(found) == 1 else 'types'}: {', '.join(found)}" for name, found in by_country]
    return "\n".join(lines)

def osii_by_country_table(df):
    """Highest O-SII/G-SII rate and number of banks per country, in percent."""
    if df is None or df.empty: return ""
    rates = pd.to_numeric(df["rate_numeric"], errors="coerce")
    table = df.assign(rate=rates.round(2))
    table = table[table["rate"] > 0].groupby("country")["rate"].agg(["max", "count"]).reset_index()
    table.columns = ["country", "highest rate (%)", "banks with a buffer"]
    return table.sort_values(["highest rate (%)", "country"], ascending=[False, True]).to_markdown(index=False)

class LLMAnalyzer:
    def __init__(self, config, rag_retriever=None):
        self.config = config
        self.rag_retriever = rag_retriever  # Optional RAG retriever for knowledge graph context
        self.guard = NumberGuard()

    def _get_llm(self, temperature):
        api_key_env = self.config.get("api_key_env", "GOOGLE_API_KEY")
        api_key = os.getenv(api_key_env)
        return ChatGoogleGenerativeAI(
            model=self.config["model_name"], 
            temperature=temperature,
            max_tokens=self.config.get("max_output_tokens", 1000),
            google_api_key=api_key,
        )

    def _clean_text(self, text, is_global=False):
        if not text: return ""
        # Eltávolítjuk a Markdown fejléc jeleket és dollárjeleket
        text = re.sub(r'^#+\s*', '', text, flags=re.MULTILINE)
        text = text.replace('$', '')
        
        # Eltávolítjuk a gyakori AI bevezető sallangokat a fejezet-összefoglalóknál
        if is_global:
            text = re.sub(r'^(Here is|Below is|This is|Here are).*?:', '', text, flags=re.IGNORECASE | re.DOTALL).strip()

        # Félkövér kiemelések átalakítása (AI tételmondatokhoz)
        text = re.sub(r'\*\*(.*?)\*\*', r'<b>\1</b>', text)

        if is_global:
            # Bulletpontok átalakítása HTML listává
            text = re.sub(r'^\s*[-*]\s+(.*)', r'<li>\1</li>', text, flags=re.MULTILINE)
            
            # Bekezdések kezelése: dupla sortörésnél vágunk
            parts = [p.strip() for p in text.split('\n\n') if p.strip()]
            final_parts = []
            
            for p in parts:
                if '<li>' in p:
                    # Ha van benne lista elem, tegyük <ul> közé
                    li_content = re.sub(r'\n+', '', p)
                    # Biztosítsuk, hogy nincs felesleges whitespace a tagek között
                    li_content = li_content.replace('</li><li>', '</li>\n<li>')
                    final_parts.append(f"<ul>{li_content}</ul>")
                else:
                    final_parts.append(f"<p>{p}</p>")
            
            text = "".join(final_parts)
        else:
            text = re.sub(r'\*|_', '', text)
            text = re.sub(r'^\s*[-*]\s+', '', text, flags=re.MULTILINE)
            
        return text.strip()

    def extract_clean_rates(self, text_list):
        if not text_list: return []
        input_text = "\n".join([f"{i+1}. {str(text)[:300]}" for i, text in enumerate(text_list)])
        prompt = f"TASK: Extract the specific SyRB rate or interval. OUTPUT FORMAT: Numbered list. ONLY the rate. INPUT:\n{input_text}"
        
        # Check cache
        model_name = self.config.get("model_name", "")
        cached_response = _cache.get(prompt=prompt, model=model_name, temperature=0.0)
        if cached_response:
            res = cached_response
        else:
            try:
                llm = self._get_llm(temperature=0.0)
                res = (llm | StrOutputParser()).invoke([HumanMessage(content=prompt)])
                # Cache the response
                _cache.set(prompt=prompt, response=res, model=model_name, temperature=0.0)
            except:
                return ["Error"]*len(text_list)
        
        try:
            lines = [line.strip() for line in res.split('\n') if line.strip()]
            results = [re.sub(r'^\d+\.?\s*', '', l) for l in lines]
            if len(results) < len(text_list): results.extend(["N/A"]*(len(text_list)-len(results)))
            return results[:len(text_list)]
        except: return ["Error"]*len(text_list)

    def extract_keywords(self, text_list, context="justification"):
        if not text_list: return []
        input_text = "\n".join([f"{i+1}. {str(text)[:500]}" for i, text in enumerate(text_list)])
        
        # Szigorúbb szakmai fókusz
        instr = (
            "Focus on the exposures covered and on the risk or intent, but name a risk only if that item states it. "
            "Take every keyword from the text of its own item; give fewer keywords if the item says little. "
            "NEVER include technical terms like 'press release', 'notification', 'official', or authority names. "
            "NO generic phrases."
        )
        
        prompt = f"""TASK: Extract up to 4 professional keywords/phrases for each numbered item.
        {instr}
        FORMAT: Return a numbered list matching the input count. Each line should ONLY contain keywords separated by commas.
        INPUT:
        {input_text}"""
        
        # Check cache
        model_name = self.config.get("model_name", "")
        cached_response = _cache.get(prompt=prompt, model=model_name, temperature=0.0)
        if cached_response:
            res = cached_response
        else:
            try:
                llm = self._get_llm(temperature=0.0)
                res = (llm | StrOutputParser()).invoke([HumanMessage(content=prompt)])
                # Cache the response
                _cache.set(prompt=prompt, response=res, model=model_name, temperature=0.0)
            except Exception as e:
                logger.error(f"Error in extract_keywords: {e}")
                return [""] * len(text_list)
        
        try:
            # Tisztább sorokra bontás
            lines = [l.strip() for l in res.split('\n') if l.strip() and (l.strip()[0].isdigit() or ',' in l)]
            results = [re.sub(r'^\d+[\.\)]\s*', '', l) for l in lines]
            
            # Ellenőrizzük a hosszt
            if len(results) < len(text_list):
                results.extend([""] * (len(text_list) - len(results)))
            return [self._checked_keywords(found, str(text)[:500]) for found, text in zip(results, text_list)]
        except Exception as e:
            logger.error(f"Error in extract_keywords: {e}")
            return [""] * len(text_list)

    @staticmethod
    def _checked_keywords(keywords, text):
        """Leave out a keyword with a number that its own item does not state."""
        parts = re.split(r",\s+", keywords)
        kept = [part for part in parts if not check_numbers(part, text)]
        if len(kept) == len(parts):
            return keywords
        logger.warning("Keywords with a number that is not in the ESRB text were left out: %s", [p for p in parts if p not in kept])
        return ", ".join(kept)

    def extract_ltv_fields(self, text_list):
        if not text_list:
            return []
        input_text = "\n".join([f"{i+1}. {str(text)[:800]}" for i, text in enumerate(text_list)])
        prompt = f"""TASK: Extract structured LTV policy details from each item.
OUTPUT: JSON array with one object per item, in the same order.
Each object must contain:
  - limits: list of LTV limit strings with % (e.g., ["80%", "90%"])
  - ftb_flag: "Yes" or "No" if a first-time buyer (FTB) exception exists
  - ftb_details: short phrase describing the FTB exception (or empty string)
  - other_exceptions: short phrase for other exceptions/quotas (or empty string)
Do NOT invent values. Use empty list/strings if not stated.
INPUT:
{input_text}"""
        
        # Check cache
        model_name = self.config.get("model_name", "")
        cached_response = _cache.get(prompt=prompt, model=model_name, temperature=0.0)
        if cached_response:
            res = cached_response
        else:
            try:
                llm = self._get_llm(temperature=0.0)
                res = (llm | StrOutputParser()).invoke([HumanMessage(content=prompt)])
                # Cache the response
                _cache.set(prompt=prompt, response=res, model=model_name, temperature=0.0)
            except Exception as e:
                logger.error(f"Error in extract_ltv_fields: {e}")
                return [{} for _ in text_list]
        
        try:
            parsed = safe_json_loads_list(res, default=[{} for _ in text_list])
            if len(parsed) < len(text_list):
                parsed.extend([{}] * (len(text_list) - len(parsed)))
            return parsed[:len(text_list)]
        except Exception as e:
            logger.error(f"Error in extract_ltv_fields: {e}")
            return [{} for _ in text_list]

    @staticmethod
    def _with_checked_quotes(results: list, items: list[dict]) -> list:
        """Empty every evidence_excerpt that is not in its Description. Callers don't use results without one."""
        checked = []
        for result, item in zip(results, items):
            quote = result.get("evidence_excerpt") if isinstance(result, dict) else None
            if quote and not quote_in_source(quote, item.get("description")):
                logger.warning("Quote not found in the ESRB description (%s): %.120s", item.get("iso2") or "?", quote)
                result = {**result, "evidence_excerpt": ""}
            checked.append(result)
        return checked

    def extract_dti_lti_fields(self, items: list[dict]) -> list[dict]:
        """
        Extract structured DTI/LTI policy details from ESRB BBM items.
        Each item should include: iso2, country, measure_short, description, related_links (optional).
        Returns list of dicts with keys:
          - country_iso2
          - country_name
          - type (DTI/LTI)
          - numerator
          - denominator
          - limits
          - legal_basis (Mandatory / Guidance / Unknown)
          - evidence_excerpt
          - confidence (high/medium/low)
        """
        if not items:
            return []

        # Keep prompt tight and verification-friendly: require direct quotes as evidence.
        input_text = "\n\n".join(
            [
                "ITEM {i}\nISO2: {iso2}\nCountry: {country}\nMeasure: {measure}\nDescription:\n{desc}\nRelated links:\n{links}".format(
                    i=idx + 1,
                    iso2=str(it.get("iso2", "")),
                    country=str(it.get("country", "")),
                    measure=str(it.get("measure_short", "")),
                    desc=str(it.get("description", "")).strip()[:2000],
                    links=str(it.get("related_links", "") or "").strip()[:500],
                )
                for idx, it in enumerate(items)
            ]
        )

        prompt = f"""TASK: From each item, extract ONLY what is explicitly stated about DTI/LTI limits.
RETURN FORMAT: JSON array with one object per item, same order.

RULES:
- Do NOT invent values.
- Prefer short phrases (max ~12 words) for numerator/denominator.
- IMPORTANT: numerator/denominator must describe the components (e.g., "total debt obligations", "gross annual income").
  Do NOT put the ratio name itself ("DTI" or "LTI") into numerator/denominator.
- limits: include numeric thresholds and any stated exceptions/allowances.
- legal_basis must be one of: "Mandatory", "Guidance", "Unknown".
- evidence_excerpt MUST quote an exact phrase from the Description that supports the limits and type.
- confidence must be one of: "high", "medium", "low".
  - high: type+limits clearly stated in Description and evidence_excerpt quotes them
  - medium: type clear but limits or basis ambiguous
  - low: unclear / not enough evidence
- limit_standard: numeric multiplier (e.g., 4.5 for 4.5x income). Extract from "X times income" or "X:1" or percentage/100.
- limit_ftb: multiplier for First-Time Buyers if explicitly stated (nullable).
- limit_btl: multiplier for Buy-to-Let/Investors if explicitly stated (nullable).
- income_basis: "Gross" (pre-tax) or "Net" (post-tax) if explicitly stated, else "Gross".
- allowance_share: percentage of volume allowed to exceed limit (e.g., "15%") if stated.

FIELDS (all required):
- country_iso2
- country_name
- type
- numerator
- denominator
- limits
- legal_basis
- evidence_excerpt
- confidence
- limit_standard (float or null)
- limit_ftb (float or null)
- limit_btl (float or null)
- income_basis ("Gross" or "Net")
- allowance_share (string like "15%" or empty)

INPUT:
{input_text}"""

        try:
            llm = self._get_llm(temperature=0.0)
            res = (llm | StrOutputParser()).invoke([HumanMessage(content=prompt)])
            parsed = safe_json_loads_list(res, default=[{} for _ in items])
            if len(parsed) < len(items):
                parsed.extend([{}] * (len(items) - len(parsed)))
            return self._with_checked_quotes(parsed, items)
        except Exception as e:
            logger.error(f"Error in extract_dti_lti_fields: {e}")
            return [{} for _ in items]

    def verify_dti_lti_fields(self, items: list[dict], extracted: list[dict]) -> list[dict]:
        """
        Second-pass self-check: verify extracted fields against the item Description.
        If any field can't be justified by the Description, blank it and downgrade confidence.
        """
        if not items:
            return []
        if not extracted:
            return [{} for _ in items]

        # Build compact verification input (include related_links for legal basis inference).
        blocks = []
        for idx, (it, ex) in enumerate(zip(items, extracted), start=1):
            blocks.append(
                "ITEM {i}\nISO2: {iso2}\nCountry: {country}\nMeasure: {measure}\nDescription:\n{desc}\nRelated links:\n{links}\nEXTRACTED_JSON:\n{ex}".format(
                    i=idx,
                    iso2=str(it.get("iso2", "")),
                    country=str(it.get("country", "")),
                    measure=str(it.get("measure_short", "")),
                    desc=str(it.get("description", "")).strip()[:2000],
                    links=str(it.get("related_links", "") or "").strip()[:500],
                    ex=json.dumps(ex, ensure_ascii=False),
                )
            )
        input_text = "\n\n".join(blocks)

        prompt = f"""TASK: Verify each EXTRACTED_JSON against the Description for each item.
RETURN FORMAT: JSON array with one object per item, same order.

VERIFICATION RULES:
- Keep a field ONLY if it is explicitly supported by the Description text.
- If not explicitly supported, set it to "" (empty string).
- If numerator/denominator equals "DTI" or "LTI" (or is just the ratio name), set it to "".
- evidence_excerpt must be an exact quote from Description; if not possible, set "".
- confidence must be:
  - "high" only if type + limits + evidence_excerpt are all supported
  - otherwise "medium" if type is supported but some fields missing
  - otherwise "low"
- legal_basis: set "Mandatory" only if Description clearly indicates binding regulation/law/requirement; set "Guidance" if it clearly indicates guidelines/recommendation; else "Unknown".

FIELDS REQUIRED (same keys as before):
- country_iso2
- country_name
- type
- numerator
- denominator
- limits
- legal_basis
- evidence_excerpt
- confidence

INPUT:
{input_text}"""

        try:
            llm = self._get_llm(temperature=0.0)
            res = (llm | StrOutputParser()).invoke([HumanMessage(content=prompt)])
            parsed = safe_json_loads_list(res, default=[{} for _ in items])
            if len(parsed) < len(items):
                parsed.extend([{}] * (len(items) - len(parsed)))
            return self._with_checked_quotes(parsed, items)
        except Exception as e:
            logger.error(f"Error in verify_dti_lti_fields: {e}")
            return [{} for _ in items]

    def validate_dti_lti_rules(
        self,
        rules: list[dict],
        use_external_search: bool = False,
        search_config: Optional[Dict[str, Any]] = None
    ) -> list[dict]:
        """
        Validate extracted DTI/LTI rules using AI.
        
        Args:
            rules: List of rule dictionaries with extracted fields
            use_external_search: Whether to use external search for validation
            
        Returns:
            List of validation results with confidence scores
        """
        if not rules:
            return []
        
        input_text = "\n\n".join([
            f"RULE {i+1}\n"
            f"Country: {r.get('country', '')}\n"
            f"Measure: {r.get('measure_code', '')}\n"
            f"Status: {r.get('implementation_status', '')}\n"
            f"Legal Form: {r.get('legal_form', '')}\n"
            f"Limit Standard: {r.get('limit_standard', '') or 'MISSING - TRY TO EXTRACT FROM DESCRIPTION'}\n"
            f"Limit FTB: {r.get('limit_ftb', '') or 'MISSING - TRY TO EXTRACT IF MENTIONED'}\n"
            f"Limit BTL: {r.get('limit_btl', '') or 'MISSING - TRY TO EXTRACT IF MENTIONED'}\n"
            f"Income Basis: {r.get('income_basis', '') or 'MISSING - TRY TO EXTRACT FROM DESCRIPTION'}\n"
            f"Allowance Share: {r.get('allowance_share', '') or 'MISSING - TRY TO EXTRACT IF MENTIONED'}\n"
            f"Regulation URL: {r.get('regulation_url', '') or 'MISSING - TRY TO EXTRACT IF MENTIONED'}\n"
            f"ESRB Description:\n{r.get('description', '')[:2000]}"
            for i, r in enumerate(rules)
        ])
        
        search_note = ""
        search_results_text = ""
        if use_external_search and search_config:
            # Perform external searches for each rule
            try:
                from grounding_validator import _google_search
                for i, rule in enumerate(rules):
                    country = rule.get('country', '')
                    measure = rule.get('measure_code', '')
                    query = f"{country} {measure} DTI LTI macroprudential limit regulation"
                    results = _google_search(query, search_config)
                    if results:
                        search_results_text += f"\n\nRULE {i+1} ({country} {measure}) External Sources:\n"
                        for j, result in enumerate(results[:3], 1):
                            search_results_text += f"{j}. {result.get('title', '')} - {result.get('link', '')}\n{result.get('snippet', '')}\n"
                search_note = "\n\nIMPORTANT: Use external sources provided below to verify facts. Always cite sources."
            except Exception as e:
                logger.warning(f"External search failed: {e}")

        prompt = f"""TASK: Validate and FILL MISSING DATA for each extracted DTI/LTI rule against the ESRB description.
RETURN FORMAT: JSON array with one object per rule, same order.

VALIDATION AND FILLING RULES:
- Verify that each extracted field is explicitly supported by the description.
- If a field is missing (e.g., limit_standard is null/empty), try to extract it from the description.
- If a field cannot be verified or found, keep the original value or mark as null.
- confidence must be one of: "high", "medium", "low"
  - high: All key fields (limit_standard, income_basis, legal_form) are clearly supported or successfully extracted
  - medium: Most fields supported but some ambiguous or partially extracted
  - low: Significant uncertainty or missing key information
- IMPORTANT: Try to fill missing limit_standard values by extracting numeric multipliers from the description (e.g., "4.5x", "6 times", "8-times income").
- If multiple standard limits exist (e.g., ranges like "3-8x" or different limits for different borrower types), extract as list and ensure notes explains what each value means.
- If limit_standard is a list, notes MUST explain what each value represents (e.g., "3x minimum, 8x maximum, decreasing by age").
- If use_external_search is enabled, you may verify against external sources but must cite them.

FIELDS (all required):
- country
- measure_code
- confidence ("high"/"medium"/"low")
- limit_standard (extract and fill if missing, or correct if wrong, or keep original)
- limit_ftb (extract and fill if missing, or null)
- limit_btl (extract and fill if missing, or null)
- income_basis (extract and fill if missing, or correct if wrong, or keep original)
- legal_form (extract and fill if missing, or correct if wrong, or keep original)
- allowance_share (extract and fill if missing, or correct if wrong, or keep original)
- regulation_url (extract URL if mentioned in description, or null)
- corrections (array of strings describing any corrections or fillings made)
- evidence (exact quote from the ESRB description that supports the result; put "..." where you leave text out; without a quote the result is not used)

{search_note}
{search_results_text}

INPUT:
{input_text}"""
        
        try:
            llm = self._get_llm(temperature=0.0)
            res = (llm | StrOutputParser()).invoke([HumanMessage(content=prompt)])
            parsed = safe_json_loads_list(res, default=[{} for _ in rules])
            if len(parsed) < len(rules):
                parsed.extend([{}] * (len(rules) - len(parsed)))
            return parsed[:len(rules)]
        except Exception as e:
            logger.error(f"Error in validate_dti_lti_rules: {e}")
            return [{} for _ in rules]
    
    def validate_dti_lti_table(
        self,
        table_rows: list[dict],
        use_external_search: bool = True,
        search_config: Optional[Dict[str, Any]] = None
    ) -> list[dict]:
        """
        Final validation pass: validate complete DTI/LTI table with AI and optional external search.
        
        Args:
            table_rows: List of dictionaries representing table rows
            use_external_search: Whether to use external search for validation
            
        Returns:
            List of validation results with confidence scores
        """
        if not table_rows:
            return []
        
        # Convert table to validation format
        table_text = "\n\n".join([
            f"ROW {i+1}\n" + "\n".join([f"{k}: {v}" for k, v in row.items()])
            for i, row in enumerate(table_rows)
        ])
        
        search_note = ""
        search_results_text = ""
        if use_external_search and search_config:
            # Perform external searches for key countries/measures
            try:
                from grounding_validator import _google_search
                seen_queries = set()
                for row in table_rows:
                    country = row.get('Country', '')
                    measure = row.get('Measure_Code', '')
                    query = f"{country} {measure} DTI LTI macroprudential limit regulation"
                    if query not in seen_queries:
                        seen_queries.add(query)
                        results = _google_search(query, search_config)
                        if results:
                            search_results_text += f"\n\n{country} {measure} External Sources:\n"
                            for j, result in enumerate(results[:2], 1):
                                search_results_text += f"{j}. {result.get('title', '')} - {result.get('link', '')}\n{result.get('snippet', '')}\n"
                search_note = "\n\nIMPORTANT: Use external sources provided below to verify facts. Cite sources for any corrections."
            except Exception as e:
                logger.warning(f"External search failed: {e}")

        prompt = f"""TASK: Perform final validation of the complete DTI/LTI table.
RETURN FORMAT: JSON array with one object per row, same order.

VALIDATION RULES:
- Verify each row against ESRB data and external sources (if enabled).
- Check for consistency across countries and measures.
- confidence must be one of: "high", "medium", "low"
  - high: All fields verified and consistent
  - medium: Most fields verified but some uncertainty
  - low: Significant issues or missing verification
- Provide corrections if needed.

FIELDS (all required):
- row_index (0-based)
- confidence ("high"/"medium"/"low")
- is_valid (true/false)
- corrections (array of strings describing corrections needed, empty if valid)
- external_sources (array of source URLs if external search used)
- notes (any additional notes)

{search_note}
{search_results_text}

TABLE:
{table_text}"""
        
        try:
            llm = self._get_llm(temperature=0.0)
            res = (llm | StrOutputParser()).invoke([HumanMessage(content=prompt)])
            parsed = safe_json_loads_list(res, default=[{} for _ in table_rows])
            if len(parsed) < len(table_rows):
                parsed.extend([{}] * (len(table_rows) - len(parsed)))
            return parsed[:len(table_rows)]
        except Exception as e:
            logger.error(f"Error in validate_dti_lti_table: {e}")
            return [{} for _ in table_rows]
    
    def confirm_dti_lti_presence(self, items: list[dict]) -> list[dict]:
        """
        Lightweight confirmation: does the Description explicitly state a DTI or LTI limit?
        Returns JSON list with:
          - country_iso2
          - type (DTI/LTI)
          - confirmed ("yes"/"no")
          - evidence_excerpt (exact quote)
          - confidence ("high"/"medium"/"low")
        """
        if not items:
            return []

        input_text = "\n\n".join(
            [
                "ITEM {i}\nISO2: {iso2}\nCountry: {country}\nMeasure: {measure}\nDescription:\n{desc}".format(
                    i=idx + 1,
                    iso2=str(it.get("iso2", "")),
                    country=str(it.get("country", "")),
                    measure=str(it.get("measure_short", "")),
                    desc=str(it.get("description", "")).strip()[:2000],
                )
                for idx, it in enumerate(items)
            ]
        )

        prompt = f"""TASK: For each item, decide if the Description explicitly states a binding DTI/LTI limit (threshold or rule).
RETURN FORMAT: JSON array with one object per item, same order.

RULES:
- confirmed must be "yes" if a DTI/LTI limit/rule is mentioned, even if the exact numeric value is not explicitly stated in the quote.
- Look for: DTI/LTI limits, debt-to-income ratios, loan-to-income ratios, income multiples (e.g., "8-times income", "6 times", "4.5x"), or similar borrower-based restrictions.
- IMPORTANT: If measure_short is "DTI" but description mentions "loan-to-income" or "mortgage", it's likely LTI (Loan-to-Income), not DTI (Debt-to-Income). Set type accordingly.
- evidence_excerpt MUST be an exact quote from Description containing the limit/rule or DTI/LTI mention.
- confidence:
  - high: numeric limit/rule clearly quoted (e.g., "DTI ratio is set at 6", "LTI ... 4 times income", "8-times his/her yearly net disposable income")
  - medium: DTI/LTI limit mentioned but exact numeric value not in quote, or limit described in general terms (e.g., "DTI limit", "loan-to-income restriction")
  - low: unclear or no DTI/LTI mention

IMPORTANT: Be inclusive - if a country has a DTI/LTI measure mentioned in the description, mark it as confirmed="yes" with at least "medium" confidence. Countries like SK, DK, LV should be included if they have DTI/LTI mentions.

FIELDS:
- country_iso2
- type (DTI or LTI - determine from description, not just measure_short)
- confirmed
- evidence_excerpt
- confidence

INPUT:
{input_text}"""

        try:
            llm = self._get_llm(temperature=0.0)
            res = (llm | StrOutputParser()).invoke([HumanMessage(content=prompt)])
            parsed = safe_json_loads_list(res, default=[{} for _ in items])
            if len(parsed) < len(items):
                parsed.extend([{}] * (len(items) - len(parsed)))
            return self._with_checked_quotes(parsed, items)
        except Exception as e:
            logger.error(f"Error in confirm_dti_lti_presence: {e}")
            return [{} for _ in items]

    def classify_news_tags(self, text_list):
        if not text_list:
            return []
        allowed = [
            "ccyb", "syrb", "bbm", "ltv", "dsti", "lti", "dti",
            "real-estate", "capital", "reciprocation"
        ]
        allowed_str = ", ".join(allowed)
        input_text = "\n".join([f"{i+1}. {str(text)[:600]}" for i, text in enumerate(text_list)])
        prompt = f"""TASK: Assign zero or more tags to each item from the allowed list.
ALLOWED TAGS: {allowed_str}
RETURN: JSON array, each entry is an array of tag strings for the matching item.
RULES: Only use allowed tags. Use [] if no tags are applicable.
INPUT:
{input_text}"""
        
        # Check cache
        model_name = self.config.get("model_name", "")
        cached_response = _cache.get(prompt=prompt, model=model_name, temperature=0.0)
        if cached_response:
            res = cached_response
        else:
            try:
                llm = self._get_llm(temperature=0.0)
                res = (llm | StrOutputParser()).invoke([HumanMessage(content=prompt)])
                # Cache the response
                _cache.set(prompt=prompt, response=res, model=model_name, temperature=0.0)
            except Exception as e:
                logger.error(f"Error in classify_news_tags: {e}")
                return [[] for _ in text_list]
        
        try:
            parsed = safe_json_loads_list(res, default=[[] for _ in text_list])
            if len(parsed) < len(text_list):
                parsed.extend([[]] * (len(text_list) - len(parsed)))
            normalized = []
            for tags in parsed[:len(text_list)]:
                if not isinstance(tags, list):
                    normalized.append([])
                    continue
                cleaned = [t for t in tags if isinstance(t, str) and t in allowed]
                normalized.append(cleaned)
            return normalized
        except Exception as e:
            logger.error(f"Error in classify_news_tags: {e}")
            return [[] for _ in text_list]

    def _write_checked(self, text_id, prompt, source, temperature, read, country=""):
        """Ask for one text whose numbers must be in `source`; "" if the model keeps a wrong one. `read` turns the answer into the text."""
        cache_key = dict(prompt=prompt, model=self.config.get("model_name", ""), temperature=temperature)
        cached, answer = _cache.get(**cache_key), {}

        def ask(correction):
            if cached and not correction:
                return read(cached)
            llm = self._get_llm(temperature=temperature)
            answer["new"] = (llm | StrOutputParser()).invoke([HumanMessage(content=prompt + correction)])
            return read(answer["new"])

        text = self.guard.write(text_id, source, ask, required=False, country=country)
        if text and answer:
            _cache.set(response=answer["new"], **cache_key)
        return text

    def summarize_text(self, text: str, instruction: str = "", text_id: str = "summary", country: str = "") -> str:
        """
        Summarize a single text using LLM.
        
        Args:
            text: Text to summarize
            instruction: Optional instruction for the summarization task
            text_id, country: Names for the log and the run report
        
        Returns:
            Summarized text, or "" if it failed or kept a number that is not in the text
        """
        if not text:
            return ""
        
        prompt = f"""TASK: {instruction if instruction else "Summarize the following text concisely."}
        
TEXT:
{text[:2000]}

Return a concise summary."""
        
        try:
            return self._write_checked(text_id, prompt, text[:2000], 0.3, self._clean_text, country)
        except Exception as e:
            logger.error(f"Error in summarize_text: {e}")
            return ""

    def generate_institutional_description(
        self,
        country: str,
        setup_data: Dict[str, Any],
        profile_context: str = "",
    ) -> str:
        """
        Describe the institutional setup from the structured data, or return "" on failure.
        The page shows the stored legal basis and website next to it; the model is not asked for sources or a score.
        """
        if not setup_data:
            return ""
        setup_str = "\n".join(f"- {k}: {v}" for k, v in setup_data.items() if v is not None and str(v).strip())
        extra = f"ADDITIONAL CONTEXT: {profile_context[:2000]}" if profile_context else ""
        prompt = f"""TASK: Write a 2-3 paragraph description of the institutional setup of macroprudential policy for {country}.
Use ONLY the data below. Do not add facts that are not in it. If the data is sparse, write less.

STRUCTURED DATA:
{setup_str}
{extra}

OUTPUT: Return valid JSON only, with this exact key:
- "description": string, 2-3 paragraphs of prose (HTML allowed: <b>, <p>)"""

        def read(answer):
            out = safe_json_loads_dict(answer, default={})
            return self._clean_text(str(out.get("description") or ""), is_global=False)

        try:
            return self._write_checked(
                f"institutional_setup_{country.lower().replace(' ', '_')}", prompt, f"{setup_str}\n{extra}", 0.2, read, country)
        except Exception as e:
            logger.error(f"Error in generate_institutional_description: {e}")
            return ""

    def summarize_news_items(self, text_list):
        if not text_list:
            return []
        input_text = "\n".join([f"{i+1}. {str(text)[:800]}" for i, text in enumerate(text_list)])
        prompt = """TASK: Summarize each item in 2-3 concise sentences.
RULES: Keep it factual and short (max ~60 words). Do not add new facts.
RETURN: JSON array of strings, in the same order as input.
INPUT:
""" + input_text
        
        # Check cache
        model_name = self.config.get("model_name", "")
        cached_response = _cache.get(prompt=prompt, model=model_name, temperature=0.2)
        if cached_response:
            res = cached_response
        else:
            try:
                llm = self._get_llm(temperature=0.2)
                res = (llm | StrOutputParser()).invoke([HumanMessage(content=prompt)])
                # Cache the response
                _cache.set(prompt=prompt, response=res, model=model_name, temperature=0.2)
            except Exception as e:
                logger.error(f"Error in summarize_news_items: {e}")
                return [""] * len(text_list)
        
        try:
            parsed = safe_json_loads_list(res, default=["" for _ in text_list])
            if len(parsed) < len(text_list):
                parsed.extend([""] * (len(text_list) - len(parsed)))
            cleaned = [str(s).strip() if isinstance(s, str) else "" for s in parsed[:len(text_list)]]
            # The page shows the publisher's own summary where this one is empty
            return [
                summary if self.guard.usable(f"news_item_{i}", summary, str(text)[:800]) else ""
                for i, (summary, text) in enumerate(zip(cleaned, text_list), 1)
            ]
        except Exception as e:
            logger.error(f"Error in summarize_news_items: {e}")
            return ["" for _ in text_list]

    def run_analysis(self, data_inputs, plot_paths, contexts):
        ccyb_df = data_inputs.get('ccyb_df')
        ccyb_changes_str = ccyb_changes_text(ccyb_df) or NO_DATA
        changes = (
            ccyb_changes_str,
            syrb_changes_text(data_inputs.get('syrb_df')),
            bbm_changes_text(data_inputs.get('bbm_df')),
        )
        ccyb_decisions_str = ccyb_decision_facts(data_inputs.get('ccyb_decisions_df'), ccyb_df)
        active_syrb_str = df_to_string(data_inputs.get('active_syrb_df'))
        active_bbm_str = bbm_type_facts(data_inputs.get('active_bbm_df'))
        bbm_decisions_str = bbm_table(data_inputs.get('bbm_decisions_df'))
        ltv_table_str = df_to_string(data_inputs.get('ltv_table_df'))
        capital_overall_str = capital_facts(data_inputs.get('capital_overall_df')) or NO_DATA
        osii_data_str = osii_by_country_table(data_inputs.get('latest_osii_df'))
        in_force = data_inputs.get('syrb_in_force_df')
        if in_force is not None and not in_force.empty:
            in_force = in_force.assign(date=start_dates(in_force), rate_numeric=[
                f"{low:g}-{high:g}" if low < high else f"{high:g}"
                for low, high in zip(in_force.get('rate_min', in_force['rate_numeric']), in_force['rate_numeric'])
            ])
            in_force = in_force[['country', 'exposure_type', 'rate_numeric', 'date']].rename(
                columns={'exposure_type': 'applies to', 'rate_numeric': 'rate (%)', 'date': 'in force since'}
            )
        
        # 1) Chart/table tasks
        chart_tasks = build_chart_tasks(
            ccyb_levels_str=ccyb_level_groups(ccyb_df) or NO_DATA,
            ccyb_gap_str=ccyb_gap_groups(ccyb_df) or NO_DATA,
            ccyb_changes_str=ccyb_changes_str,
            ccyb_trend_str=month_end_facts(data_inputs.get('ccyb_trend_df')),
            ccyb_decisions_str=ccyb_decisions_str,
            active_syrb_str=active_syrb_str,
            syrb_decisions_str=changes[1] or NO_DATA,
            active_bbm_str=active_bbm_str,
            bbm_decisions_str=bbm_decisions_str,
            ltv_table_str=ltv_table_str,
            capital_overall_str=capital_overall_str,
            syrb_in_force_str=df_to_string(in_force),
            syrb_trend_str=month_end_facts(data_inputs.get('syrb_trend_df')),
            bbm_trend_str=month_end_facts(data_inputs.get('bbm_trend_df')),
        )
        results = run_tasks(analyzer=self, tasks=chart_tasks, plot_paths=plot_paths)
        
        # 1b) OSII/GSII analysis task
        if osii_data_str:
            logger.info("  🧠 Analysis: osii_analysis...")
            osii_task = build_osii_analysis_task(osii_data_str)
            results[osii_task.id] = run_task(analyzer=self, task=osii_task)

        # 2) Section summaries
        logger.info("  🧠 Section Summaries...")
        for t in build_section_tasks(results, *changes):
            results[t.id] = run_task(analyzer=self, task=t)

        # 3) Global summary
        logger.info("  🧠 Global Summary...")
        exec_task = build_global_task(results, *changes)
        results[exec_task.id] = run_task(analyzer=self, task=exec_task)

        return results
    
    def analyze_knowledge_graph(self, graph_data, summary_data):
        """
        Analyze the knowledge graph and compare it with existing data tables.
        Uses RAG retriever to provide relevant context from the knowledge graph.
        
        Args:
            graph_data: Dict with 'nodes' and 'edges' lists
            summary_data: Dict with summary statistics from tables (CCyB, SyRB, BBM counts)
        
        Returns:
            Analysis text comparing graph insights with table data
        """
        if not graph_data or not graph_data.get('nodes'):
            return "Knowledge graph data not available for analysis."
        
        nodes = graph_data.get('nodes', [])
        edges = graph_data.get('edges', [])
        
        # Count nodes by type
        country_count = len([n for n in nodes if n.get('group') == 'country'])
        ccyb_count = len([n for n in nodes if n.get('group') == 'ccyb'])
        syrb_count = len([n for n in nodes if n.get('group') == 'syrb'])
        osii_count = len([n for n in nodes if n.get('group') == 'osii'])
        bbm_count = len([n for n in nodes if n.get('group') == 'bbm'])
        
        # Count edges by type
        has_edges = len([e for e in edges if e.get('label') == 'HAS'])
        similar_edges = len([e for e in edges if e.get('label') == 'SIMILAR'])
        similar_measure_edges = len([e for e in edges if e.get('label') == 'SIMILAR_MEASURE'])
        coexists_edges = len([e for e in edges if e.get('label') == 'COEXISTS'])
        
        # Build summary text
        graph_summary = f"""
Knowledge Graph Statistics:
- Countries: {country_count}
- CCyB measures: {ccyb_count}
- SyRB measures: {syrb_count}
- O-SII measures: {osii_count}
- BBM measures: {bbm_count}
- Total nodes: {len(nodes)}
- Total edges: {len(edges)}
  - HAS (country → measure): {has_edges}
  - SIMILAR (similar countries): {similar_edges}
  - SIMILAR_MEASURE (similar measures): {similar_measure_edges}
  - COEXISTS (measures in same country): {coexists_edges}

Table Data Summary:
- Active CCyB countries: {summary_data.get('active_ccyb', 'N/A')}
- Active SyRB countries: {summary_data.get('active_syrb', 'N/A')}
- Active BBM countries: {summary_data.get('active_bbm', 'N/A')}
"""
        
        # Use RAG retriever to get relevant context
        rag_context = ""
        if self.rag_retriever:
            try:
                # Retrieve context for key queries
                queries = [
                    "similar countries policy mix",
                    "countries with multiple measures",
                    "regional patterns",
                    "measure adoption trends"
                ]
                all_contexts = []
                for query in queries:
                    contexts = self.rag_retriever.retrieve_context(query, top_k=3)
                    for ctx in contexts:
                        if ctx.get('text') not in [c.get('text') for c in all_contexts]:
                            all_contexts.append(ctx)
                
                if all_contexts:
                    rag_context = "\n\nRelevant Knowledge Graph Context:\n"
                    rag_context += "\n".join([f"- {ctx.get('text')}" for ctx in all_contexts[:10]])
            except Exception as e:
                logger.warning(f"RAG context retrieval failed: {e}")
        
        prompt = f"""Analyze the knowledge graph data and compare it with the table-based summary data.

TASK: Provide a concise analysis (3-4 paragraphs) that:
1. Identifies key insights from the knowledge graph structure
2. Compares graph statistics with table-based counts (validate consistency)
3. Highlights interesting patterns or relationships visible in the graph
4. Notes any discrepancies or additional insights the graph reveals

Focus on:
- Policy mix patterns (which countries use multiple measures)
- Regional similarities or differences
- Measure adoption patterns
- Any notable clusters or outliers

GRAPH DATA:
{graph_summary}
{rag_context}

OUTPUT: Write a professional analysis in 3-4 paragraphs, focusing on actionable insights."""
        
        try:
            llm = self._get_llm(temperature=0.3)
            res = (llm | StrOutputParser()).invoke([HumanMessage(content=prompt)])
            return self._clean_text(res, is_global=False)
        except Exception as e:
            logger.error(f"Error in analyze_knowledge_graph: {e}")
            return f"Graph analysis unavailable. Graph contains {len(nodes)} nodes and {len(edges)} edges."
    
    def extract_ltv_rule_ai(self, description: str, country: str) -> Optional[Dict[str, Any]]:
        """
        Extract LTV rule from description using AI.
        
        Args:
            description: Measure description
            country: Country ISO2 code
            
        Returns:
            Dictionary with extracted fields or None
        """
        prompt = f"""TASK: Extract LTV (Loan-to-Value) rule details from the description.
RETURN FORMAT: JSON object.

Do NOT use a single "standard" LTV. Group caps by borrower/use:
- limit_ftb_ooo: first-time buyer (FTB) and/or owner-occupied (OOO). Display string e.g. "90% (FTB); 80% (OOO)". An unlabeled residential cap is OOO.
- limit_ssb_btl: second/subsequent buyer (SSB) and/or buy-to-let (BTL). e.g. "90% (SSB); 70% (BTL)".
- other_limits: other differentiations as keywords with optional % (green, secondary home, FX, commercial). e.g. "green 90%".
- exception_quota: share of new lending allowed above the cap (NOT an LTV). e.g. "15% of FTB lending".
- notes: conditions that do not fit the columns.

Never dump every percentage in the text into a limit column. Ignore GDP%, tolerance/volume shares, and values below 40% unless clearly an LTV.

FIELDS (all required, use null for missing):
- limit_ftb_ooo (string or null)
- limit_ssb_btl (string or null)
- other_limits (string or null)
- exception_quota (string or null)
- notes (string or null)

INPUT:
Country: {country}
Description: {description[:2000]}"""
        
        try:
            llm = self._get_llm(temperature=0.0)
            res = (llm | StrOutputParser()).invoke([HumanMessage(content=prompt)])
            parsed = safe_json_loads_dict(res)
            return parsed if parsed else None
        except Exception as e:
            logger.warning(f"Error in extract_ltv_rule_ai: {e}")
            return None
    
    def validate_ltv_rules(
        self,
        rules: list[dict],
        descriptions: list[str],
        use_external_search: bool = False,
        search_config: Optional[Dict[str, Any]] = None
    ) -> list[dict]:
        """
        Validate extracted LTV rules using AI.
        
        Args:
            rules: List of rule dictionaries with extracted fields
            descriptions: List of ESRB descriptions (for context)
            use_external_search: Whether to use external search for validation
            
        Returns:
            List of validation results with confidence scores
        """
        if not rules:
            return []
        
        input_text = "\n\n".join([
            f"RULE {i+1}\n"
            f"Country: {r.get('country', '')}\n"
            f"Status: {r.get('implementation_status', '')}\n"
            f"Legal Form: {r.get('legal_form', '')}\n"
            f"FTB/OOO: {r.get('limit_ftb_ooo', '') or 'MISSING - EXTRACT FTB OR OWNER-OCCUPIED LTV IF PRESENT'}\n"
            f"SSB/BTL: {r.get('limit_ssb_btl', '') or 'MISSING - EXTRACT SUBSEQUENT-BUYER OR BUY-TO-LET LTV IF PRESENT'}\n"
            f"Other limits: {r.get('other_limits', '') or 'MISSING - GREEN/SECONDARY HOME/FX IF MENTIONED'}\n"
            f"Exception Quota: {r.get('exception_quota', '') or 'MISSING - VOLUME SHARE ABOVE THE CAP IF MENTIONED'}\n"
            f"ESRB Description:\n{descriptions[i] if i < len(descriptions) else ''}"
            for i, r in enumerate(rules)
        ])
        
        search_note = ""
        search_results_text = ""
        if use_external_search and search_config:
            try:
                from grounding_validator import _google_search
                for i, rule in enumerate(rules):
                    country = rule.get('country', '')
                    query = f"{country} LTV loan-to-value macroprudential limit regulation"
                    results = _google_search(query, search_config)
                    if results:
                        search_results_text += f"\n\nRULE {i+1} ({country}) External Sources:\n"
                        for j, result in enumerate(results[:3], 1):
                            search_results_text += f"{j}. {result.get('title', '')} - {result.get('link', '')}\n{result.get('snippet', '')}\n"
                search_note = "\n\nIMPORTANT: Use external sources provided below to verify facts. Always cite sources."
            except Exception as e:
                logger.warning(f"External search failed: {e}")
        
        prompt = f"""TASK: Validate and FILL MISSING DATA for each extracted LTV rule against the ESRB description.
RETURN FORMAT: JSON array with one object per rule, same order.

VALIDATION AND FILLING RULES:
- Verify that each extracted field is explicitly supported by the description.
- There is no "standard" LTV column. Use FTB/OOO, SSB/BTL, and other_limits.
- If a field is missing, extract it only when the description supports it.
- Do not treat portfolio shares (e.g. 15% of new lending) as LTV caps.
- Unlabeled residential LTV caps belong in limit_ftb_ooo as OOO.
- confidence must be one of: "high", "medium", "low"
- If use_external_search is enabled, you may verify against external sources but must cite them.

FIELDS (all required):
- country
- confidence ("high"/"medium"/"low")
- limit_ftb_ooo (string e.g. "90% (FTB)" or null)
- limit_ssb_btl (string e.g. "70% (BTL)" or null)
- other_limits (string e.g. "green 90%" or null)
- exception_quota (extract and fill if missing, or null)
- legal_form (extract and fill if missing, or correct if wrong, or keep original)
- notes (extract and fill if missing, or null)
- corrections (array of strings describing any corrections or fillings made)
- evidence (exact quote from the ESRB description that supports the result; put "..." where you leave text out; without a quote the result is not used)

{search_note}
{search_results_text}

INPUT:
{input_text}"""
        
        try:
            llm = self._get_llm(temperature=0.0)
            res = (llm | StrOutputParser()).invoke([HumanMessage(content=prompt)])
            parsed = safe_json_loads_list(res, default=[{} for _ in rules])
            if len(parsed) < len(rules):
                parsed.extend([{}] * (len(rules) - len(parsed)))
            return parsed[:len(rules)]
        except Exception as e:
            logger.error(f"Error in validate_ltv_rules: {e}")
            return [{} for _ in rules]
    
    def validate_ltv_table(
        self,
        table_rows: list[dict],
        use_external_search: bool = True,
        search_config: Optional[Dict[str, Any]] = None
    ) -> list[dict]:
        """
        Final validation pass: validate complete LTV table with AI and optional external search.
        
        Args:
            table_rows: List of dictionaries representing table rows
            use_external_search: Whether to use external search for validation
            
        Returns:
            List of validation results with confidence scores
        """
        if not table_rows:
            return []
        
        # Convert table to validation format
        table_text = "\n\n".join([
            f"ROW {i+1}\n" + "\n".join([f"{k}: {v}" for k, v in row.items()])
            for i, row in enumerate(table_rows)
        ])
        
        search_note = ""
        search_results_text = ""
        if use_external_search and search_config:
            try:
                from grounding_validator import _google_search
                seen_queries = set()
                for row in table_rows:
                    country = row.get('Country', '')
                    query = f"{country} LTV loan-to-value macroprudential limit regulation"
                    if query not in seen_queries:
                        seen_queries.add(query)
                        results = _google_search(query, search_config)
                        if results:
                            search_results_text += f"\n\n{country} External Sources:\n"
                            for j, result in enumerate(results[:2], 1):
                                search_results_text += f"{j}. {result.get('title', '')} - {result.get('link', '')}\n{result.get('snippet', '')}\n"
                search_note = "\n\nIMPORTANT: Use external sources provided below to verify facts. Cite sources for any corrections."
            except Exception as e:
                logger.warning(f"External search failed: {e}")
        
        prompt = f"""TASK: Perform final validation of the complete LTV table.
RETURN FORMAT: JSON array with one object per row, same order.

VALIDATION RULES:
- Verify each row against ESRB data and external sources (if enabled).
- Check for consistency across countries.
- confidence must be one of: "high", "medium", "low"
  - high: All fields verified and consistent
  - medium: Most fields verified but some uncertainty
  - low: Significant uncertainty or inconsistencies
- Update any fields that can be corrected or filled based on external sources.

FIELDS (all required):
- Country
- confidence ("high"/"medium"/"low")
- Limit_FTB_OOO (verify or correct, or null)
- Limit_SSB_BTL (verify or correct, or null)
- Other_Limits (verify or correct, or null)
- Exception_Quota (verify or correct, or null)
- Legal_Form (verify or correct)
- Implementation_Status (verify or correct)
- Notes (verify or correct, or null)
- corrections (array of strings describing any corrections made)
- evidence (short quote supporting the validation)

{search_note}
{search_results_text}

INPUT:
{table_text}"""
        
        try:
            llm = self._get_llm(temperature=0.0)
            res = (llm | StrOutputParser()).invoke([HumanMessage(content=prompt)])
            parsed = safe_json_loads_list(res, default=[{} for _ in table_rows])
            if len(parsed) < len(table_rows):
                parsed.extend([{}] * (len(table_rows) - len(parsed)))
            return parsed[:len(table_rows)]
        except Exception as e:
            logger.error(f"Error in validate_ltv_table: {e}")
            return [{} for _ in table_rows]
    
    def get_rag_context(self, query: str, top_k: int = 5) -> str:
        """
        Get RAG context from knowledge graph for a query.
        
        Args:
            query: Search query string
            top_k: Number of top results to return
        
        Returns:
            Formatted context string for LLM prompts
        """
        if not self.rag_retriever:
            return ""
        
        try:
            contexts = self.rag_retriever.retrieve_context(query, top_k=top_k)
            if not contexts:
                return ""
            
            context_text = "\n".join([f"- {ctx.get('text')}" for ctx in contexts])
            return f"\nKnowledge Graph Context:\n{context_text}\n"
        except Exception as e:
            logger.warning(f"RAG context retrieval failed for query '{query}': {e}")
            return ""