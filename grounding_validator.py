import json
import logging
import os
import re
from dataclasses import dataclass
from typing import Any, Dict, List, Optional

from langchain_core.messages import HumanMessage
from langchain_core.output_parsers import StrOutputParser
from langchain_google_genai import ChatGoogleGenerativeAI
from langgraph.graph import END, StateGraph

from llm.untrusted import with_source_rule
from llm_analysis import df_to_string

logger = logging.getLogger(__name__)


DEFAULT_ANALYSIS_IDS = [
    "executive_summary",
    "ccyb_section_summary",
    "syrb_section_summary",
    "bbm_section_summary",
    "capital_overall_section_summary",
    "ccyb_diffusion_analysis",
    "ccyb_history_analysis",
    "ccyb_level_analysis",
    "risk_analysis_text",
    "ccyb_decisions_analysis",
    "syrb_trend_analysis",
    "syrb_sectoral_analysis",
    "syrb_active_analysis",
    "syrb_decisions_analysis",
    "bbm_analysis",
    "bbm_diffusion_analysis",
    "bbm_decisions_analysis",
    "capital_overall_analysis",
]


ANALYSIS_CONSTRAINTS = {
    "executive_summary": (
        "STRUCTURE: 4-5 paragraphs, each 5-6 sentences. "
        "Each paragraph must start with a <b>bold topic sentence</b>."
    ),
    "ccyb_section_summary": "STRUCTURE: 1-2 bullet points using '-' prefix. Each bullet 3-4 sentences.",
    "syrb_section_summary": "STRUCTURE: 1-2 bullet points using '-' prefix. Each bullet 3-4 sentences.",
    "bbm_section_summary": "STRUCTURE: 1-2 bullet points using '-' prefix. Each bullet 3-4 sentences.",
}


def _get_llm(config: Dict[str, Any], temperature: float = 0.2):
    return with_source_rule(ChatGoogleGenerativeAI(
        model=config["model_name"],
        temperature=temperature,
        max_tokens=config.get("max_output_tokens", 1000),
    ))


# Use centralized JSON parser
from utils.json_parser import safe_json_loads as _safe_json_loads


def _invoke_json(llm, prompt: str, retry_suffix: str = "", default: Optional[Any] = None) -> Any:
    res = (llm | StrOutputParser()).invoke([HumanMessage(content=prompt)])
    parsed = _safe_json_loads(res)
    if parsed is not None:
        return parsed
    if retry_suffix:
        res = (llm | StrOutputParser()).invoke([HumanMessage(content=prompt + retry_suffix)])
        parsed = _safe_json_loads(res)
        if parsed is not None:
            return parsed
    return default


def _fallback_claims(analyses: Dict[str, str], analysis_ids: List[str]) -> List[Dict[str, Any]]:
    claims = []
    for analysis_id in analysis_ids:
        text = analyses.get(analysis_id, "") or ""
        sentences = [s.strip() for s in re.split(r"(?<=[.!?])\s+", text) if s.strip()]
        for sent in sentences[:3]:
            claims.append({"analysis_id": analysis_id, "claim": sent})
    return claims


def _build_data_context(data_inputs: Dict[str, Any]) -> str:
    parts = [
        "LATEST CCyB TABLE:\n" + df_to_string(data_inputs.get("latest_ccyb_df")),
        "LATEST SyRB TABLE:\n" + df_to_string(data_inputs.get("latest_syrb_df")),
        "ACTIVE SyRB TABLE:\n" + df_to_string(data_inputs.get("active_syrb_df")),
        "LATEST BBM TABLE:\n" + df_to_string(data_inputs.get("latest_bbm_df")),
        "CAPITAL OVERALL TABLE:\n" + df_to_string(data_inputs.get("capital_overall_df")),
    ]
    
    # Add knowledge graph summary if available
    graph_data = data_inputs.get("knowledge_graph_data")
    if graph_data:
        nodes = graph_data.get("nodes", [])
        edges = graph_data.get("edges", [])
        if nodes:
            country_count = len([n for n in nodes if n.get("group") == "country"])
            ccyb_count = len([n for n in nodes if n.get("group") == "ccyb"])
            syrb_count = len([n for n in nodes if n.get("group") == "syrb"])
            osii_count = len([n for n in nodes if n.get("group") == "osii"])
            bbm_count = len([n for n in nodes if n.get("group") == "bbm"])
            
            has_edges = len([e for e in edges if e.get("label") == "HAS"])
            similar_edges = len([e for e in edges if e.get("label") == "SIMILAR"])
            similar_measure_edges = len([e for e in edges if e.get("label") == "SIMILAR_MEASURE"])
            
            graph_summary = f"""KNOWLEDGE GRAPH SUMMARY:
- Countries: {country_count}
- CCyB measures: {ccyb_count}
- SyRB measures: {syrb_count}
- O-SII measures: {osii_count}
- BBM measures: {bbm_count}
- HAS relationships (country → measure): {has_edges}
- SIMILAR relationships (similar countries): {similar_edges}
- SIMILAR_MEASURE relationships (similar measures): {similar_measure_edges}
"""
            parts.append(graph_summary)
    
    return "\n\n".join(parts)


def _summarize_trend(df, date_col: str, value_cols: List[str]) -> str:
    if df is None or df.empty:
        return "No trend data available."
    df = df.sort_values(date_col)
    start = df.iloc[0]
    end = df.iloc[-1]
    lines = [f"Start date: {start[date_col]} | End date: {end[date_col]}"]
    for col in value_cols:
        if col in df.columns:
            lines.append(
                f"{col}: start={start[col]}, end={end[col]}, max={df[col].max()}"
            )
    return "\n".join(lines)


def _build_chart_context(data: Dict[str, Any]) -> str:
    parts = []
    agg_trend = data.get("agg_trend_df")
    if agg_trend is not None and not agg_trend.empty:
        parts.append("CCyB Adoption Trend:\n" + _summarize_trend(agg_trend, "date", ["n_positive"]))

    syrb_trend = data.get("syrb_trend_df")
    if syrb_trend is not None and not syrb_trend.empty:
        parts.append(
            "SyRB Trend:\n" + _summarize_trend(syrb_trend, "date", ["General SyRB", "Sectoral SyRB"])
        )

    bbm_trend = data.get("bbm_trend_df")
    if bbm_trend is not None and not bbm_trend.empty:
        parts.append("BBM Trend:\n" + _summarize_trend(bbm_trend, "date", ["n_countries"]))

    return "\n\n".join(parts) if parts else "No chart context available."


@dataclass
class ValidatorState:
    analyses: Dict[str, str]
    analysis_ids: List[str]
    data_context: str
    chart_context: str
    claims: List[Dict[str, Any]]
    claim_checks: List[Dict[str, Any]]
    revised_analyses: Dict[str, str]


class GroundingValidator:
    def __init__(self, llm_config: Dict[str, Any], report_path: str, clean_text_func):
        self.llm_config = llm_config
        self.report_path = report_path
        self.clean_text = clean_text_func

    def _extract_claims(self, state: ValidatorState) -> ValidatorState:
        llm = _get_llm(self.llm_config, temperature=0.1)
        analysis_payload = {k: state.analyses.get(k, "") for k in state.analysis_ids}
        prompt = (
            "TASK: Extract 3-6 factual claims from each analysis. "
            "Claims should be verifiable and include numbers, rates, directions, or country references. "
            "Return ONLY JSON array with objects: {\"analysis_id\": \"...\", \"claims\": [\"...\"]}.\n"
            f"INPUT:\n{json.dumps(analysis_payload)}"
        )
        try:
            parsed = _invoke_json(
                llm,
                prompt,
                retry_suffix="\nIMPORTANT: Return ONLY valid JSON. No prose, no markdown.",
                default=None,
            )
            if parsed is None:
                raise ValueError("Claim extraction did not return valid JSON.")
            claims = []
            for item in parsed:
                analysis_id = item.get("analysis_id")
                for claim in item.get("claims", [])[:3]:
                    if analysis_id and claim:
                        claims.append({"analysis_id": analysis_id, "claim": claim})
            state.claims = claims
        except Exception as exc:
            logger.error(f"Claim extraction failed: {exc}")
            state.claims = _fallback_claims(state.analyses, state.analysis_ids)
        return state

    def _verify_claims(self, state: ValidatorState) -> ValidatorState:
        llm = _get_llm(self.llm_config, temperature=0.1)
        checks = []
        for item in state.claims:
            claim = item["claim"]
            prompt = (
                "TASK: Verify the CLAIM using DATA CONTEXT and CHART CONTEXT. "
                "Respond in JSON with keys: verdict (supported/contradicted/unclear), "
                "correction (if contradicted), evidence (short).\n\n"
                f"CLAIM: {claim}\n\nDATA CONTEXT:\n{state.data_context}\n\nCHART CONTEXT:\n{state.chart_context}"
            )
            try:
                verdict_obj = _invoke_json(
                    llm,
                    prompt,
                    retry_suffix="\nIMPORTANT: Return ONLY valid JSON. No prose, no markdown.",
                    default=None,
                )
                if verdict_obj is None:
                    raise ValueError("Verification did not return valid JSON.")
            except Exception:
                verdict_obj = {"verdict": "unclear", "correction": "", "evidence": ""}
            verdict_obj.update({"analysis_id": item["analysis_id"], "claim": claim})
            checks.append(verdict_obj)
        state.claim_checks = checks
        return state

    def _revise_text(self, state: ValidatorState) -> ValidatorState:
        llm = _get_llm(self.llm_config, temperature=0.3)
        revised = dict(state.analyses)

        issue_map: Dict[str, List[Dict[str, Any]]] = {}
        for chk in state.claim_checks:
            verdict = str(chk.get("verdict", "")).lower()
            if verdict in ("contradicted", "unclear"):
                issue_map.setdefault(chk["analysis_id"], []).append(chk)

        for analysis_id, issues in issue_map.items():
            original = state.analyses.get(analysis_id, "")
            constraints = ANALYSIS_CONSTRAINTS.get(analysis_id, "")

            prompt = (
                "TASK: Revise the ANALYSIS text to correct any unsupported or contradicted claims. "
                "Use only DATA CONTEXT to ground facts. "
                "Keep the tone professional and concise. "
                f"{constraints}\n\n"
                f"ANALYSIS ID: {analysis_id}\n"
                f"ORIGINAL TEXT:\n{original}\n\n"
                f"ISSUES:\n{json.dumps(issues)}\n\n"
                f"DATA CONTEXT:\n{state.data_context}\n"
            )

            try:
                res = (llm | StrOutputParser()).invoke([HumanMessage(content=prompt)])
                is_global = analysis_id in {
                    "executive_summary",
                    "ccyb_section_summary",
                    "syrb_section_summary",
                    "bbm_section_summary",
                }
                revised[analysis_id] = self.clean_text(res, is_global=is_global)
            except Exception as exc:
                logger.error(f"Revision failed for {analysis_id}: {exc}")
                revised[analysis_id] = original

        state.revised_analyses = revised
        return state

    def run(self, analyses: Dict[str, str], data_inputs: Dict[str, Any], data: Dict[str, Any]) -> Dict[str, str]:
        analysis_ids = [a for a in DEFAULT_ANALYSIS_IDS if a in analyses]
        state = ValidatorState(
            analyses=analyses,
            analysis_ids=analysis_ids,
            data_context=_build_data_context(data_inputs),
            chart_context=_build_chart_context(data),
            claims=[],
            claim_checks=[],
            revised_analyses={},
        )

        graph = StateGraph(ValidatorState)
        graph.add_node("extract_claims", self._extract_claims)
        graph.add_node("verify_claims", self._verify_claims)
        graph.add_node("revise_text", self._revise_text)
        graph.set_entry_point("extract_claims")
        graph.add_edge("extract_claims", "verify_claims")
        graph.add_edge("verify_claims", "revise_text")
        graph.add_edge("revise_text", END)
        compiled = graph.compile()

        final_state = compiled.invoke(state)
        report_path = self.report_path
        if report_path:
            try:
                if isinstance(final_state, dict):
                    report_payload = {
                        "claims": final_state.get("claims", []),
                        "claim_checks": final_state.get("claim_checks", []),
                    }
                else:
                    report_payload = {
                        "claims": final_state.claims,
                        "claim_checks": final_state.claim_checks,
                    }
                os.makedirs(os.path.dirname(report_path), exist_ok=True)
                with open(report_path, "w", encoding="utf-8") as f:
                    json.dump(report_payload, f, ensure_ascii=False, indent=2)
            except Exception as exc:
                logger.warning(f"Failed to write validation report: {exc}")

        if isinstance(final_state, dict):
            return final_state.get("revised_analyses") or analyses
        return final_state.revised_analyses or analyses
