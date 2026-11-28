"""Cruce con el technical desk.

Dos usos, separados a propósito:
  1. view_for(): lo que el PM puede ver. Sólo la PREDICCIÓN del debate (dirección, niveles, horizonte y votos
     por rol) con corte <= fecha de decisión. Nunca el estado resuelto ni el movimiento posterior: eso se calcula
     con precios futuros y sería mirar el futuro.
  2. scorecard(): cómo vienen resolviendo los debates (confirmados, anulados, vencidos) y si coinciden con el
     PM de reglas en la misma fecha. Es evaluación, no entra a ninguna decisión.
"""
from __future__ import annotations

import glob
import json
from datetime import date, datetime, time
from pathlib import Path

from .features import compute_features, rule_view
from .models import NY

PREDICTION_FIELDS = ("scenario", "direction", "family", "confirmation", "invalidation", "targets", "horizon_sessions")
FINAL_OK = ("CONFIRMED", "TARGET")
FINAL_BAD = ("INVALIDATED",)


def load_debates(globs: list[str], root: Path | None = None) -> list[dict]:
    """Debates de todos los evaluation.json; si un debate aparece varias veces gana el de datos más recientes."""
    best: dict[str, dict] = {}
    for pattern in globs:
        pat = str(Path(root) / pattern) if root and not Path(pattern).is_absolute() else pattern
        for f in glob.glob(pat, recursive=True):
            try:
                data = json.loads(Path(f).read_text(encoding="utf-8"))
            except (OSError, ValueError):
                continue
            for d in data.get("debates", []):
                key = d.get("debate")
                # evaluaciones viejas no traen 'ticker': sale del nombre del debate (AMD-2026-05-01-...)
                if key and not d.get("ticker"):
                    d = {**d, "ticker": key.split("-")[0]}
                if not d.get("ticker") or not d.get("cutoff"):
                    continue
                if key and (key not in best or (d.get("data_through") or "") > (best[key].get("data_through") or "")):
                    best[key] = d
    return sorted(best.values(), key=lambda d: (d.get("ticker", ""), d.get("cutoff", "")))


def _prediction(row: dict) -> dict:
    return {k: row.get(k) for k in PREDICTION_FIELDS if row.get(k) not in (None, [], "")}


def view_for(debates: list[dict], ticker: str, asof: date, max_age_days: int) -> dict | None:
    """Última predicción del desk para el ticker con corte <= asof (sin resultados)."""
    cands = [d for d in debates if d.get("ticker") == ticker and d.get("cutoff")
             and date.fromisoformat(d["cutoff"]) <= asof
             and (asof - date.fromisoformat(d["cutoff"])).days <= max_age_days]
    if not cands:
        return None
    d = max(cands, key=lambda x: x["cutoff"])
    moderator, votes, roles = {}, {"BULLISH": 0, "BEARISH": 0, "NEUTRAL": 0, "ABSTAIN": 0}, {}
    for r in d.get("rows", []):
        tf = r.get("timeframe")
        is_abstain = r.get("scenario") == "ABSTAIN"
        if r.get("role") == "moderator":
            moderator[tf] = {"scenario": "ABSTAIN"} if is_abstain else _prediction(r)
            continue
        roles.setdefault(r.get("role"), {})[tf] = "ABSTAIN" if is_abstain else r.get("direction")
        key = "ABSTAIN" if is_abstain else (r.get("direction") or "NEUTRAL")
        votes[key if key in votes else "NEUTRAL"] += 1
    return {"cutoff": d["cutoff"], "prompt_version": d.get("prompt_version"), "moderator": moderator,
            "roles": roles, "votes": votes}


def _final_kind(status: str | None) -> str:
    s = (status or "").upper()
    if s.startswith(FINAL_OK):
        return "ACIERTO"
    if s.startswith(FINAL_BAD):
        return "ERROR"
    if s.startswith("EXPIRED"):
        return "VENCIDO"
    if s in ("ABSTAIN", ""):
        return "ABSTENCION"
    return "ABIERTO"


def scorecard(engine, debates: list[dict]) -> dict:
    """Resolución de las predicciones del moderador y cruce con el PM de reglas a la misma fecha (PIT)."""
    cfg, st = engine.cfg, engine.store
    rows, tickers = [], sorted({d["ticker"] for d in debates if d.get("ticker")})
    if tickers:
        oldest = min(date.fromisoformat(d["cutoff"]) for d in debates if d.get("cutoff"))
        today = engine.clock().astimezone(NY).date()
        engine.sync(tickers + [cfg.core_symbol], lookback_days=(today - oldest).days + 150)
    for d in debates:
        cutoff = date.fromisoformat(d["cutoff"])
        asof = datetime.combine(cutoff, time(19, 0), tzinfo=NY)
        f = compute_features(st, d["ticker"], asof, cfg.core_symbol)
        rv = rule_view(f, cfg.pm, held=False, current_stop=None) if f else {}
        rules = "COMPRA" if rv.get("buy_eligible") else ("SIN_DATOS" if not f else "NO_COMPRA")
        for r in d.get("rows", []):
            if r.get("role") != "moderator":
                continue
            direction = r.get("direction") if r.get("scenario") != "ABSTAIN" else None
            agree = None
            if direction == "BULLISH":
                agree = rules == "COMPRA"
            elif direction == "BEARISH":
                agree = rules == "NO_COMPRA"
            rows.append({"ticker": d["ticker"], "cutoff": d["cutoff"], "timeframe": r.get("timeframe"),
                         "direction": direction or "ABSTAIN", "status": r.get("status"),
                         "result": _final_kind(r.get("status")), "rules": rules,
                         "rules_blockers": rv.get("buy_blockers", []), "agree_with_rules": agree,
                         "move_pct": d.get("move_pct")})
    closed = [r for r in rows if r["result"] in ("ACIERTO", "ERROR", "VENCIDO")]
    summary = {
        "debates": len(debates), "moderator_calls": len(rows),
        "abstentions": sum(r["result"] == "ABSTENCION" for r in rows),
        "open": sum(r["result"] == "ABIERTO" for r in rows), "closed": len(closed),
        "hits": sum(r["result"] == "ACIERTO" for r in closed), "errors": sum(r["result"] == "ERROR" for r in closed),
        "expired": sum(r["result"] == "VENCIDO" for r in closed),
        "agree": sum(r["agree_with_rules"] is True for r in rows),
        "disagree": sum(r["agree_with_rules"] is False for r in rows),
    }
    return {"summary": summary, "rows": rows}


def scorecard_md(sc: dict) -> str:
    s = sc["summary"]
    L = ["# Technical desk × fondo sombra — cómo resuelven los debates", "",
         f"{s['debates']} debates · {s['moderator_calls']} llamadas del moderador (D y W) · "
         f"{s['abstentions']} abstenciones · {s['open']} abiertas · {s['closed']} cerradas "
         f"({s['hits']} aciertos, {s['errors']} errores, {s['expired']} vencidas)", "",
         f"Coincidencia con el PM de reglas en la misma fecha: {s['agree']} coinciden, {s['disagree']} no "
         "(BULLISH = la regla compraría; BEARISH = la regla no compraría).", ""]
    if s["closed"] < 30:
        L += [f"Muestra chica ({s['closed']} cerradas): no alcanza para sacar conclusiones.", ""]
    L += ["| Ticker | Corte | TF | Moderador | Resultado | Estado | PM de reglas | ¿Coinciden? | Movimiento posterior |",
          "|---|---|---|---|---|---|---|---|---:|"]
    for r in sc["rows"]:
        agree = {True: "sí", False: "no", None: "—"}[r["agree_with_rules"]]
        mv = f"{r['move_pct']:+.2f}%".replace(".", ",") if isinstance(r.get("move_pct"), (int, float)) else "n/d"
        rules = r["rules"] + (f" ({', '.join(r['rules_blockers'])})" if r["rules"] == "NO_COMPRA" else "")
        L.append(f"| {r['ticker']} | {r['cutoff']} | {r['timeframe']} | {r['direction']} | {r['result']} | "
                 f"{r['status']} | {rules} | {agree} | {mv} |")
    L += ["", "_El resultado y el movimiento usan precios posteriores al corte: son evaluación y nunca entran al PM._",
          ""]
    return "\n".join(L)


def load_for_engine(engine, root: Path | None = None) -> list[dict]:
    return load_debates(engine.cfg.technical.eval_globs, root)


__all__ = ["load_debates", "view_for", "scorecard", "scorecard_md", "load_for_engine"]
