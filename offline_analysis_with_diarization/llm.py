"""Минимальный изолированный LLM-клиент (llama.cpp OpenAI-совместимый /v1).

НЕ импортирует offline_analysis.llm. Поведение (seed, thinking off, retries,
extract_json) намеренно совпадает с production offline-конвейером, чтобы
результаты эксперимента были сопоставимы.
"""
from __future__ import annotations

import json

import requests

from . import config

OllamaError = ConnectionError


class LLMClient:
    """Один POST /chat/completions за вызов chat_json()."""

    def __init__(self, model: str | None = None, host: str | None = None, timeout: int | None = None):
        self.model = model or config.LLM_MODEL
        self.host = (host or config.LLM_HOST).rstrip("/")
        self.timeout = timeout if timeout is not None else config.LLM_TIMEOUT

    def chat_json(
        self,
        system: str,
        user: str,
        temperature: float | None = None,
        num_ctx: int = config.PIPELINE_NUM_CTX,
        num_predict: int = config.PIPELINE_NUM_PREDICT,
        seed: int = config.PIPELINE_SEED,
        think: bool = False,
        retries: int = config.PIPELINE_RETRIES,
    ) -> dict:
        """Возвращает {"content": str, "raw": dict}.

        think=False обязательно: thinking-модель «съедает» num_predict на
        размышление, и в content может не остаться JSON.
        """
        if temperature is None:
            temperature = config.PIPELINE_TEMPERATURE
        payload = {
            "model": self.model,
            "stream": False,
            "messages": [
                {"role": "system", "content": system},
                {"role": "user", "content": user},
            ],
            "temperature": temperature,
            "num_ctx": num_ctx,
            "num_predict": num_predict,
            "seed": seed,
        }
        if not think:
            payload["chat_template_kwargs"] = {"enable_thinking": False}

        last_error = None
        resp = None
        for attempt in range(retries + 1):
            try:
                r = requests.post(self.host + "/chat/completions", json=payload, timeout=self.timeout)
                if r.status_code == 200:
                    resp = r
                    last_error = None
                    break
                last_error = f"llama.cpp HTTP {r.status_code}: {r.text[:500]}"
            except requests.RequestException as exc:
                last_error = f"llama.cpp request failed (attempt {attempt + 1}/{retries + 1}): {exc}"

        if last_error is not None:
            raise OllamaError(last_error)

        data = resp.json()
        content = ""
        choices = data.get("choices", [])
        if choices and isinstance(choices[0], dict):
            message = choices[0].get("message", {})
            if isinstance(message, dict):
                content = message.get("content", "")
        if not content:
            content = data.get("response", "")
        return {"content": content, "raw": data}


def extract_json(text: str) -> dict:
    """Достаёт первый JSON-объект из ответа модели (markdown, noise, обрывы)."""
    text = (text or "").strip()
    candidates = [text]
    if "```" in text:
        for chunk in text.split("```"):
            chunk = chunk.strip()
            if chunk.startswith("json"):
                chunk = chunk[4:].strip()
            candidates.append(chunk)
    for cand in candidates:
        start = cand.find("{")
        end = cand.rfind("}")
        if start != -1 and end > start:
            frag = cand[start : end + 1]
            try:
                obj = json.loads(frag)
                if isinstance(obj, dict):
                    return obj
            except json.JSONDecodeError:
                continue

    # Fallback: обрыв по num_predict — закрыть «висящие» структуры.
    for cand in candidates:
        start = cand.find("{")
        if start == -1:
            continue
        frag = cand[start:]
        open_obj = frag.count("{") - frag.count("}")
        open_arr = frag.count("[") - frag.count("]")
        if open_obj < 0 or open_arr < 0:
            continue
        closed = frag.rstrip().rstrip(',"')
        closed = closed + "]" * max(open_arr, 0) + "}" * max(open_obj, 0)
        try:
            obj = json.loads(closed)
            if isinstance(obj, dict):
                return obj
        except json.JSONDecodeError:
            continue
    return {}
