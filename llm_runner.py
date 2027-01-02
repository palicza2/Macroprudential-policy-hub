from __future__ import annotations

import logging
from typing import Dict

from langchain_core.messages import HumanMessage
from langchain_core.output_parsers import StrOutputParser

from llm_tasks import LLMTask, NO_DATA
from llm.cache import LLMCache
from utils.retry import retry_with_backoff

logger = logging.getLogger(__name__)

# Initialize cache instance
_cache = LLMCache()


def run_tasks(
    *,
    analyzer,
    tasks,
    plot_paths: Dict[str, object],
    default_retries: int = 2,
    sleep_s: float = 1.0,
) -> Dict[str, str]:
    results: Dict[str, str] = {}
    model_name = analyzer.config.get("model_name", "")
    
    for t in tasks:
        logger.info(f"  🧠 Elemzés: {t.id}...")
        answer = {}  # the last raw answer of the model, for the cache

        # An empty table would make the model write from memory
        if t.data.strip() == NO_DATA:
            logger.warning(f"  No data for {t.id}; no text written")
            results[t.id] = ""
            continue
        
        # Build prompt with data
        full_prompt = t.prompt + (f"\nDATA:\n{t.data}" if t.data else "")
        img_key = t.img or ""
        
        # The cache key holds the chart's name, not its content. Without data the key
        # would never change, so an outdated comment would be reused forever.
        cacheable = bool(t.data) or not t.img

        # Check cache first
        cached_response = _cache.get(
            prompt=t.prompt,
            data=t.data,
            img_key=img_key,
            model=model_name,
            temperature=t.temp
        ) if cacheable else None
        
        # Make API call with exponential backoff retry
        @retry_with_backoff(
            max_retries=default_retries + 1,  # +1 because first attempt is not a retry
            initial_delay=sleep_s,
            max_delay=60.0,
            exceptions=(Exception,)
        )
        def _call_llm(correction):
            img_path = plot_paths.get(t.img) if t.img else None
            img_b64 = None
            if img_path and hasattr(img_path, "exists") and img_path.exists():
                try:
                    img_b64 = img_path.read_bytes()
                    import base64
                    img_b64 = base64.b64encode(img_b64).decode("utf-8")
                except Exception:
                    img_b64 = None

            content = [{"type": "text", "text": full_prompt + correction}]
            if img_b64:
                content.append({"type": "image_url", "image_url": {"url": f"data:image/png;base64,{img_b64}"}})

            llm = analyzer._get_llm(temperature=t.temp)
            answer["new"] = (llm | StrOutputParser()).invoke([HumanMessage(content=content)])
            return analyzer._clean_text(answer["new"], is_global=t.clean_global)

        def _ask(correction):
            if cached_response and not correction:
                logger.debug(f"  ✅ Cache hit for {t.id}")
                return analyzer._clean_text(cached_response, is_global=t.clean_global)
            return _call_llm(correction)

        try:
            results[t.id] = analyzer.guard.write(t.id, t.source or t.data, _ask, required=t.required)
            # Only a text that passed the number check is worth keeping
            passed = not any(e["text"] == t.id and e["outcome"] != "corrected" for e in analyzer.guard.entries)
            if cacheable and passed and answer.get("new"):
                _cache.set(
                    prompt=t.prompt,
                    response=answer["new"],
                    data=t.data,
                    img_key=img_key,
                    model=model_name,
                    temperature=t.temp
                )
        except Exception as exc:
            logger.warning(f"LLM task failed ({t.id}) after retries: {exc}")
            results[t.id] = "N/A"
    return results


def run_task(*, analyzer, task: LLMTask, default_retries: int = 2, sleep_s: float = 1.0) -> str:
    return run_tasks(
        analyzer=analyzer, tasks=[task], plot_paths={}, default_retries=default_retries, sleep_s=sleep_s
    )[task.id]
