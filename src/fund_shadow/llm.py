"""Transporte LLM mínimo y estricto (OpenRouter / Ollama) sin dependencias externas.

Reglas aprendidas en el technical desk:
  - finish_reason distinto de 'stop' es inválido (respuesta truncada), aunque el JSON parezca válido.
  - content null o vacío es inválido.
  - OpenRouter: sólo modelos ':free' salvo allow_paid (validado en config).
  - La API key nunca se guarda en trazas ni en errores.
"""
from __future__ import annotations

import json
import os
import time
import urllib.error
import urllib.request
from dataclasses import dataclass, field
from typing import Protocol

from .config import LLMConfig

OPENROUTER_URL = "https://openrouter.ai/api/v1/chat/completions"


@dataclass
class LLMResult:
    status: str                     # VALID | INVALID_TRUNCATED | INVALID_EMPTY | TRANSPORT_ERROR | NO_API_KEY
    content: str | None = None
    finish_reason: str | None = None
    model_resolved: str | None = None
    tokens_in: int | None = None
    tokens_out: int | None = None
    elapsed_ms: int = 0
    attempts: int = 0
    error: str | None = None
    raw: list[dict] = field(default_factory=list)


class Transport(Protocol):
    def complete(self, messages: list[dict], cfg: LLMConfig) -> dict:
        """Devuelve {'content','finish_reason','model','tokens_in','tokens_out','raw'} o lanza excepción."""


class HttpTransport:
    def complete(self, messages: list[dict], cfg: LLMConfig) -> dict:
        if cfg.provider == "openrouter":
            # mismo criterio que src/agentic/model_transport.py: el .env del repo usa 'openrouter'
            key = (os.getenv(cfg.api_key_env) or os.getenv("OPENROUTER_API_KEY") or os.getenv("openrouter") or "").strip()
            if not key:
                raise PermissionError("NO_API_KEY")
            body = {"model": cfg.model, "messages": messages, "temperature": 0, "max_tokens": cfg.max_tokens,
                    "response_format": {"type": "json_object"}}
            if cfg.reasoning is not None:
                body["reasoning"] = cfg.reasoning
            raw = self._post(cfg.base_url or OPENROUTER_URL, body, cfg.timeout_s,
                             {"Authorization": f"Bearer {key}", "X-Title": "Quantia fund-shadow"})
            ch = (raw.get("choices") or [{}])[0]
            usage = raw.get("usage") or {}
            return {"content": (ch.get("message") or {}).get("content"), "finish_reason": ch.get("finish_reason"),
                    "model": raw.get("model"), "tokens_in": usage.get("prompt_tokens"),
                    "tokens_out": usage.get("completion_tokens"), "raw": raw}
        base = (cfg.base_url or os.getenv("OLLAMA_URL") or "http://localhost:11434").rstrip("/")
        body = {"model": cfg.model, "messages": messages, "stream": False, "format": "json", "think": False,
                "options": {"temperature": 0, "num_predict": cfg.max_tokens}}
        raw = self._post(f"{base}/api/chat", body, cfg.timeout_s, {})
        return {"content": (raw.get("message") or {}).get("content"), "finish_reason": raw.get("done_reason"),
                "model": raw.get("model"), "tokens_in": raw.get("prompt_eval_count"),
                "tokens_out": raw.get("eval_count"), "raw": raw}

    @staticmethod
    def _post(url: str, body: dict, timeout: int, headers: dict) -> dict:
        req = urllib.request.Request(url, data=json.dumps(body).encode(), method="POST",
                                     headers={"Content-Type": "application/json", **headers})
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            detail = exc.read().decode("utf-8", "replace")[:300] if exc.fp else ""
            raise RuntimeError(f"HTTP {exc.code}: {detail}") from None


def call_llm(transport: Transport, messages: list[dict], cfg: LLMConfig) -> LLMResult:
    res = LLMResult(status="TRANSPORT_ERROR")
    t0 = time.monotonic()
    for attempt in range(1, cfg.max_attempts + 1):
        res.attempts = attempt
        try:
            out = transport.complete(messages, cfg)
        except PermissionError as exc:
            res.status, res.error = "NO_API_KEY", str(exc)
            break
        except Exception as exc:
            res.status, res.error = "TRANSPORT_ERROR", f"{type(exc).__name__}: {exc}"[:300]
            continue
        res.raw.append({k: v for k, v in out.items() if k != "raw"} | {"raw_keys": sorted((out.get("raw") or {}))})
        res.content, res.finish_reason = out.get("content"), out.get("finish_reason")
        res.model_resolved, res.tokens_in, res.tokens_out = out.get("model"), out.get("tokens_in"), out.get("tokens_out")
        if res.finish_reason != "stop":
            res.status, res.error = "INVALID_TRUNCATED", f"finish_reason={res.finish_reason}"
            continue
        if not (res.content or "").strip():
            res.status, res.error = "INVALID_EMPTY", "content vacío"
            continue
        res.status, res.error = "VALID", None
        break
    res.elapsed_ms = int((time.monotonic() - t0) * 1000)
    return res
