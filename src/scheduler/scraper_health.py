"""Salud de la lectura de cartera de Cocos: circuit breaker y estado compartido.

El 04/12/2026 Cocos rediseñó Portfolio y el loop del scraper reintentó cada
~6 s durante tres días (~9.500 scrapes y ~1.260 logins), mientras las alertas
mostraban síntomas aguas abajo en vez de la causa. Este módulo:

* espacia los reintentos con backoff exponencial por tipo de falla,
* abre un incidente una sola vez (con causa) y lo cierra al recuperar,
* deja el estado en ``logs/incidents/portfolio_health.json`` para que el
  watchdog, el bot y el agente de guardia lean la misma verdad.

La lógica es pura (reloj inyectable) para poder testearla sin scheduler.
"""

from __future__ import annotations

import json
import os
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable, Optional

INCIDENTS_DIR = Path(os.getenv("INCIDENTS_DIR", "/app/logs/incidents"))
HEALTH_FILE = "portfolio_health.json"
INCIDENTS_LOG = "incidents.jsonl"

# Fallas deterministas: reintentar no las arregla, se abre incidente al primer intento.
DETERMINISTIC = {"layout_changed", "validation_failed", "auth_failed", "access_blocked"}

SIGNATURE_LABELS = {
    "layout_changed": "Cocos cambió la página de Portfolio: tenencia visible, 0 posiciones parseadas",
    "validation_failed": "El snapshot de Cocos no pasa la validación",
    "low_confidence": "El parser de Cocos devuelve datos con confianza baja",
    "timeout": "Cocos no carga Portfolio a tiempo",
    "auth_failed": "La sesión o el login de Cocos fallan",
    "access_blocked": "Cocos bloqueó el acceso del scraper",
}


def classify_failure(exc: BaseException) -> str:
    """Firma estable de la falla; agrupa reintentos y decide el backoff."""
    name = type(exc).__name__
    text = str(exc)
    if name == "CocosLayoutChangedError":
        return "layout_changed"
    if name in ("CocosAuthenticationError", "CocosSessionExpiredError"):
        return "auth_failed"
    if name == "CocosAccessBlockedError":
        return "access_blocked"
    if "Validación fallida" in text:
        return "validation_failed"
    if text.startswith("Confidence "):
        return "low_confidence"
    if "Timeout" in name:
        return "timeout"
    return f"error:{name}"


def describe(signature: str) -> str:
    return SIGNATURE_LABELS.get(signature, f"Error no clasificado ({signature})")


@dataclass
class FailureDecision:
    signature: str
    count: int
    retry_after_s: int
    opened: bool  # True la primera vez que este incidente pasa a abierto


@dataclass
class ScraperBreaker:
    base_s: int = 60
    max_s: int = 1800
    open_after: int = 3
    clock: Callable[[], float] = time.time
    signature: Optional[str] = None
    count: int = 0
    since: Optional[float] = None
    is_open: bool = False
    detail: str = ""
    forensics: Optional[str] = None
    _history: list = field(default_factory=list, repr=False)

    def record_failure(self, signature: str, detail: str = "", forensics: Optional[str] = None) -> FailureDecision:
        now = self.clock()
        if signature != self.signature:
            # Otra causa: cuenta nueva, pero si ya estaba abierto no se re-alerta por el cambio de firma
            # salvo que la nueva sea determinista (cambia el diagnóstico).
            was_open = self.is_open
            self.signature, self.count, self.since = signature, 0, self.since or now
            self.is_open = was_open and signature not in DETERMINISTIC
        self.count += 1
        self.detail = detail[:500]
        if forensics:
            self.forensics = forensics
        retry = min(self.base_s * 2 ** (self.count - 1), self.max_s)
        threshold = 1 if signature in DETERMINISTIC else self.open_after
        opened = not self.is_open and self.count >= threshold
        if opened:
            self.is_open = True
        return FailureDecision(signature, self.count, int(retry), opened)

    def record_success(self) -> bool:
        """Devuelve True si cerró un incidente abierto (para avisar la recuperación)."""
        recovered = self.is_open
        self.signature, self.count, self.since, self.is_open = None, 0, None, False
        self.detail, self.forensics = "", None
        return recovered

    def state(self, *, next_retry_at: Optional[float] = None) -> dict:
        return {
            "status": "down" if self.is_open else ("degraded" if self.count else "ok"),
            "signature": self.signature,
            "cause": describe(self.signature) if self.signature else None,
            "count": self.count,
            "since": _iso(self.since),
            "detail": self.detail or None,
            "forensics": self.forensics,
            "next_retry_at": _iso(next_retry_at),
            "updated_at": _iso(self.clock()),
        }


def _iso(ts: Optional[float]) -> Optional[str]:
    return datetime.fromtimestamp(ts, tz=timezone.utc).isoformat() if ts else None


def write_health(state: dict, directory: Path = INCIDENTS_DIR) -> None:
    """Escritura atómica; nunca rompe el loop del scraper."""
    try:
        directory.mkdir(parents=True, exist_ok=True)
        tmp = directory / f".{HEALTH_FILE}.tmp"
        tmp.write_text(json.dumps(state, ensure_ascii=False, indent=2), encoding="utf-8")
        os.replace(tmp, directory / HEALTH_FILE)
    except Exception:  # noqa: BLE001
        pass


def append_incident_event(event: dict, directory: Path = INCIDENTS_DIR) -> None:
    try:
        directory.mkdir(parents=True, exist_ok=True)
        with open(directory / INCIDENTS_LOG, "a", encoding="utf-8") as fh:
            fh.write(json.dumps(event, ensure_ascii=False) + "\n")
    except Exception:  # noqa: BLE001
        pass


def read_health(directory: Path = INCIDENTS_DIR) -> Optional[dict]:
    try:
        return json.loads((directory / HEALTH_FILE).read_text(encoding="utf-8"))
    except Exception:  # noqa: BLE001
        return None


def portfolio_down_reason(directory: Path = INCIDENTS_DIR) -> Optional[str]:
    """Causa si la lectura de cartera tiene un incidente abierto; None si está sana o no hay dato."""
    state = read_health(directory)
    if state and state.get("status") == "down":
        return state.get("cause") or state.get("signature") or "lectura de cartera caída"
    return None


def render_open_alert(decision: FailureDecision, breaker: ScraperBreaker) -> str:
    lines = [
        "🚨 <b>Cocos: no puedo leer la cartera</b>",
        f"Causa: {describe(decision.signature)}.",
    ]
    if breaker.detail:
        lines.append(f"Detalle: <code>{_escape(breaker.detail[:200])}</code>")
    lines += [
        "Efecto: análisis, riesgo y pre-cierre usan el último snapshot válido. "
        "No ejecutes planes nuevos sin revisar la cartera en Cocos.",
        f"Reintento con backoff: próximo en {_fmt_s(decision.retry_after_s)} (máx. {_fmt_s(breaker.max_s)}). "
        "El vigilante no reintenta análisis mientras esto siga abierto.",
    ]
    if breaker.forensics:
        lines.append(f"Evidencia: <code>{_escape(breaker.forensics)}</code>")
    lines.append("Te aviso cuando se recupere.")
    return "\n".join(lines)


def render_recovered_alert(signature: Optional[str], count: int, since: Optional[float], clock=time.time) -> str:
    mins = int((clock() - since) / 60) if since else None
    dur = f" tras {mins} min" if mins is not None else ""
    return (
        f"✅ <b>Cocos: lectura de cartera recuperada</b>{dur}.\n"
        f"Causa previa: {describe(signature) if signature else 'n/d'} · {count} intento(s) fallido(s)."
    )


def _fmt_s(seconds: int) -> str:
    return f"{seconds // 60} min" if seconds >= 60 else f"{seconds} s"


def _escape(text: str) -> str:
    return text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
