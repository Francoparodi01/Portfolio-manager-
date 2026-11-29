"""Diagnóstico del modelo de /agente. Corre dentro de cocos_telegram_bot.
No imprime la key, ni prompts, ni contenido del modelo: solo estados, tiempos y tokens."""
import asyncio, os, sys, time
from pathlib import Path
import httpx

sys.path.insert(0, "/app")
OR = "https://openrouter.ai/api/v1"
key = (os.getenv("OPENROUTER_API_KEY") or os.getenv("openrouter") or "").strip()
model = os.getenv("QUANTIA_AGENT_MODEL", "")
cfg_tokens = int(os.getenv("QUANTIA_OPENROUTER_MAX_TOKENS", "4096"))
cfg_timeout = float(os.getenv("QUANTIA_AGENT_MODEL_TIMEOUT_SECONDS", "60"))
effort = os.getenv("QUANTIA_OPENROUTER_REASONING_EFFORT", "low")
ollama = (os.getenv("QUANTIA_AGENT_OLLAMA_URL") or os.getenv("OLLAMA_URL") or "http://host.docker.internal:11434").rstrip("/")
print(f"CONFIG provider={os.getenv('QUANTIA_AGENT_PROVIDER')} model={model} max_tokens={cfg_tokens} "
      f"timeout={cfg_timeout}s effort={effort} key_present={bool(key)} key_len={len(key)}")

try:
    from src.agentic.prompt_context import load_agent_prompt_context
    context = load_agent_prompt_context(Path("/app")).text
except Exception as exc:
    context = "Quantia portfolio context unavailable: " + type(exc).__name__
SYSTEM = ("You are the Quantia controller. Return exactly one JSON object: "
          '{"kind":"tool","tool":"portfolio_snapshot","arguments":{}} or {"kind":"final","answer":"..."}.\n\n' + context)
USER = "Goal:\n¿Cómo está mi cartera hoy?\nElegí una sola herramienta si falta evidencia."


async def probe(client, max_tokens):
    body = {"model": model, "messages": [{"role": "system", "content": SYSTEM}, {"role": "user", "content": USER}],
            "stream": False, "temperature": 0.0, "max_tokens": max_tokens,
            "response_format": {"type": "json_object"}, "provider": {"require_parameters": True},
            "reasoning": {"effort": effort, "exclude": True}}
    t = time.monotonic()
    try:
        r = await client.post(f"{OR}/chat/completions", json=body,
                              headers={"Authorization": f"Bearer {key}", "X-Title": "Quantia Agent diag"})
    except httpx.HTTPError as exc:
        print(f"CHAT max_tokens={max_tokens} NETWORK {type(exc).__name__} after {time.monotonic()-t:.1f}s")
        return
    dt = time.monotonic() - t
    try:
        b = r.json()
    except ValueError:
        print(f"CHAT max_tokens={max_tokens} http={r.status_code} {dt:.1f}s body_not_json"); return
    if "error" in b or r.status_code >= 400:
        e = b.get("error") or {}
        print(f"CHAT max_tokens={max_tokens} http={r.status_code} {dt:.1f}s error_code={e.get('code')} "
              f"msg={str(e.get('message'))[:160]!r}"); return
    c = (b.get("choices") or [{}])[0]
    u = b.get("usage") or {}
    rt = (u.get("completion_tokens_details") or {}).get("reasoning_tokens")
    content = (c.get("message") or {}).get("content") or ""
    print(f"CHAT max_tokens={max_tokens} http={r.status_code} {dt:.1f}s finish={c.get('finish_reason')} "
          f"native={c.get('native_finish_reason')} prompt_tok={u.get('prompt_tokens')} "
          f"completion_tok={u.get('completion_tokens')} reasoning_tok={rt} content_chars={len(content)} "
          f"provider={b.get('provider')} over_timeout={dt > cfg_timeout}")


async def main():
    async with httpx.AsyncClient(timeout=180) as client:
        if key:
            try:
                r = await client.get(f"{OR}/key", headers={"Authorization": f"Bearer {key}"})
                d = (r.json() or {}).get("data") or {}
                print(f"KEY http={r.status_code} limit={d.get('limit')} remaining={d.get('limit_remaining')} "
                      f"usage={d.get('usage')} free_tier={d.get('is_free_tier')}")
            except Exception as exc:
                print(f"KEY failed {type(exc).__name__}")
            for mt in sorted({cfg_tokens, 8192}):
                await probe(client, mt)
        try:
            r = await client.get(f"{ollama}/api/tags", timeout=10)
            print("OLLAMA models=" + ",".join(m.get("name", "?") for m in r.json().get("models", [])))
        except Exception as exc:
            print(f"OLLAMA unreachable {type(exc).__name__}")

asyncio.run(main())
