"""Puntos de entrada para el scheduler. Todo apagado por defecto.

FUND_SHADOW_ENABLED=true            activa los jobs
FUND_SHADOW_TELEGRAM_ENABLED=true   el caller puede enviar el texto devuelto a Telegram
FUND_SHADOW_CONFIG=ruta             config (default config/fund_shadow.json)

Horarios sugeridos (ART):
  - daily_job      19:00 L-V   (cierre NY + 30' es 17:30/18:30 ART según horario de verano de EE.UU.)
  - vigia_job      12:00 y 16:30 L-V (config.vigia_times_art)
  - weekly_report  viernes, dentro de daily_job (config.weekly_report_weekday=4)
  - gems_job       domingo 20:00 (SEC + precios del viernes; el PM del lunes lo usa)
  - x_job          L-V 18:45 (procesa la carpeta x-inbox); x_ingest_text para el comando /x del bot
  - pm_job         lunes 19:15, después del daily_job: ve el depósito del lunes y
                   sus órdenes se ejecutan en la apertura del martes
"""
from __future__ import annotations

import logging
import os
import threading
from datetime import datetime
from pathlib import Path

from .config import load_config
from .cronista import status_text, weekly_report
from .engine import FundEngine
from .models import NY
from .gems import report_md as gems_report_md
from .gems import run_gems
from .pm import format_pm, run_pm
from .sec import HttpSecSource
from .xdesk import format_ingest, ingest, process_inbox
from .prices import YFinanceProvider
from .store import Store
from .vigia import format_alerts, watch

log = logging.getLogger(__name__)
DEFAULT_CONFIG = "config/fund_shadow.json"
# Los jobs del scheduler corren en hilos: este lock evita que dos procesen la misma rueda a la vez.
_LOCK = threading.Lock()


def _flag(name: str) -> bool:
    return os.getenv(name, "false").strip().lower() in {"1", "true", "yes", "on"}


def enabled() -> bool:
    return _flag("FUND_SHADOW_ENABLED")


def telegram_enabled() -> bool:
    return _flag("FUND_SHADOW_TELEGRAM_ENABLED")


def build_engine(config_path: str | None = None, provider=None, clock=None) -> FundEngine:
    cfg = load_config(config_path or os.getenv("FUND_SHADOW_CONFIG", DEFAULT_CONFIG))
    store = Store(cfg.db_path)
    engine = FundEngine(cfg, store, provider or YFinanceProvider(), clock)
    engine.init_accounts()
    return engine


def daily_job(config_path: str | None = None, provider=None, clock=None, force: bool = False) -> str | None:
    res = daily_job_full(config_path, provider, clock, force)
    return res["text"] if res else None


def daily_job_full(config_path: str | None = None, provider=None, clock=None, force: bool = False) -> dict | None:
    """Como daily_job, pero devuelve también la ruta del resumen semanal si se generó."""
    if not (force or enabled()):
        log.info("fund_shadow daily_job omitido: FUND_SHADOW_ENABLED=false")
        return None
    with _LOCK:
        return _daily(config_path, provider, clock)


def _daily(config_path, provider, clock) -> dict:
    eng = build_engine(config_path, provider, clock)
    report = None
    out = eng.run()
    lines = [status_text(eng.store, eng.cfg)]
    if out.get("blocked"):
        lines.append(f"⚠️ corrida frenada en {out['blocked']['session']}: faltan velas {out['blocked']['missing']}")
    if out.get("synced") and out["synced"].get("errors"):
        lines.append(f"⚠️ errores de precios: {out['synced']['errors']}")
    now = eng.clock()
    if now.astimezone(NY).weekday() == eng.cfg.weekly_report_weekday and out.get("processed"):
        report = write_weekly_report(eng)
        lines.append(f"Resumen semanal: {report.name}")
    return {"text": "\n".join(lines), "report": report}


def vigia_job(config_path: str | None = None, provider=None, clock=None, force: bool = False) -> str | None:
    if not (force or enabled()):
        return None
    with _LOCK:
        eng = build_engine(config_path, provider, clock)
        return format_alerts(watch(eng)) or None


def write_weekly_report(eng: FundEngine, week_key: str | None = None) -> Path:
    md = weekly_report(eng.store, eng.cfg, week_key, datetime.now(NY))
    out_dir = Path(eng.cfg.db_path).parent / "reports"
    out_dir.mkdir(parents=True, exist_ok=True)
    if week_key:
        wk = week_key
    elif "**Semana " in md:
        wk = md.split("**Semana ")[1].split("**")[0]
    else:
        wk = "sin-datos"
    path = out_dir / f"resumen_{wk}.md"
    path.write_text(md, encoding="utf-8")
    return path


def weekly_report_job(config_path: str | None = None, provider=None, week_key: str | None = None,
                      force: bool = False) -> str | None:
    if not (force or enabled()):
        return None
    eng = build_engine(config_path, provider)
    return str(write_weekly_report(eng, week_key))


def pm_job(config_path: str | None = None, provider=None, clock=None, transport=None,
           force: bool = False) -> str | None:
    """Corre el PM asignado a cada cuenta (reglas o LLM). Idempotente por semana."""
    if not (force or enabled()):
        return None
    with _LOCK:
        eng = build_engine(config_path, provider, clock)
        eng.run()  # idempotente: asegura que el depósito del lunes ya esté registrado antes de decidir
        results = [run_pm(eng, acc, transport=transport) for acc in eng.cfg.pm.assignments]
        return format_pm(results)


def gems_job(config_path: str | None = None, provider=None, clock=None, sec=None, transport=None,
             force: bool = False) -> str | None:
    """Analista de Gemas semanal. Necesita SEC_USER_AGENT='Nombre email'."""
    if not (force or enabled()):
        return None
    with _LOCK:
        return _gems(config_path, provider, clock, sec, transport)


def _gems(config_path, provider, clock, sec, transport) -> str:
    eng = build_engine(config_path, provider, clock)
    g = eng.cfg.gems
    res = run_gems(eng, sec or HttpSecSource(g.cache_dir, g.sec_user_agent_env, g.cache_max_age_days),
                   transport=transport)
    if res["status"] != "OK":
        return f"Gemas: {res['status']} {res.get('error', '')}".strip()
    out = Path(eng.cfg.db_path).parent / "gems"
    out.mkdir(parents=True, exist_ok=True)
    path = out / f"{res['run_id']}.md"
    path.write_text(gems_report_md(eng.store, res["run_id"]), encoding="utf-8")
    errs = f" · sin datos SEC: {len(res['errors'])}" if res["errors"] else ""
    return (f"Gemas · CARTERA FICTICIA: {res['analyzed']} analizadas, {res['passed']} pasan el filtro{errs}\n"
            f"Top: {', '.join(res['top']) or 'ninguna'}\nFichas: {path}")


def _sec(eng):
    g = eng.cfg.gems
    return HttpSecSource(g.cache_dir, g.sec_user_agent_env, g.cache_max_age_days)


def x_ingest_text(text: str, config_path: str | None = None, provider=None, clock=None, sec=None, fetcher=None,
                  transport=None, force: bool = False) -> str | None:
    """Para el comando /x del bot: recibe el mensaje (link de x.com, con o sin texto pegado) y devuelve la respuesta."""
    if not (force or enabled()):
        return None
    eng = build_engine(config_path, provider, clock)
    return format_ingest(ingest(eng, text, "telegram", sec or _sec(eng), fetcher, transport))


def x_job(config_path: str | None = None, provider=None, clock=None, sec=None, fetcher=None, transport=None,
          force: bool = False) -> str | None:
    if not (force or enabled()):
        return None
    with _LOCK:
        eng = build_engine(config_path, provider, clock)
        res = process_inbox(eng, sec or _sec(eng), fetcher, transport)
    return "\n\n".join(format_ingest(r) for r in res) or None


def status_job(config_path: str | None = None) -> str | None:
    """Texto para /fondo."""
    if not enabled():
        return None
    eng = build_engine(config_path)
    return status_text(eng.store, eng.cfg)


def weekly_report_text(config_path: str | None = None, week_key: str | None = None) -> str | None:
    """Markdown del resumen semanal para /fondo resumen."""
    if not enabled():
        return None
    eng = build_engine(config_path)
    return weekly_report(eng.store, eng.cfg, week_key, datetime.now(NY))
