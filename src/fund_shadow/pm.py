"""Portfolio Manager semanal: modo 'rules' (control determinista) y modo 'llm'.

El LLM sólo elige acciones (BUY / SELL / HOLD / SKIP) sobre un paquete PIT. Entrada, stop,
objetivos y tamaño los calcula el código; el gate valida todo antes de registrar órdenes.
El mantenimiento de riesgo (trailing stop que sólo sube) es el mismo para todas las cuentas.
"""
from __future__ import annotations

import hashlib
import json
import re
from datetime import datetime
from decimal import Decimal

from pydantic import BaseModel, ConfigDict, Field

from .features import compute_features, rule_view, watch_zone
from .llm import HttpTransport, LLMResult, Transport, call_llm
from .models import EPS, NY, SYMBOL_PATTERN, iso, iso_week_key, pkey

PM_PROMPT_VERSION = "fund-shadow-pm-prompt-v3"
PACKET_VERSION = "fund-shadow-pm-packet-v1"
DECISION_VERSION = "fund-shadow-pm-decision-v1"

SYSTEM_PROMPT = """You are the Portfolio Manager (PM) of a FICTITIOUS paper-trading fund. Nothing you decide moves real money.
Each Monday after the US close you decide actions for the satellite sleeve of one account.

Hard rules enforced by code (you cannot change them):
- Spot stocks/ETFs only. No leverage, no shorting, no withdrawals.
- The system computes entry, stop, targets and position size. Stops are never lowered.
- Risk per position is capped at {risk}% of NAV.
- At most {max_new} NEW positions this week. BUY on a symbol already held adds to it.

Your job: choose one action per candidate: BUY, SELL (only if held), HOLD (held, keep it) or SKIP (not held, do nothing).
- Use ONLY the data in the packet. Do not invent news, earnings, prices or numbers.
- Some candidates carry a 'fundamentals' block from the Gems analyst (SEC filings, point-in-time): growth, margins,
  valuation, drawdown, why it fell and risks. Weigh it with the technical data; a gem can still be a bad entry today.
- Some candidates carry a 'news' block: claims from posts curated by the owner, kept ONLY if corroborated by an SEC
  filing or a primary source. Treat them as context, not as a signal by themselves.
- Some candidates carry a 'technical' block: the latest call of the technical desk (Elliott, Wyckoff, structure and
  momentum analysts plus a moderator) made on or before today, with levels and horizon. It is an opinion, not a fact;
  ABSTAIN means the desk saw no clear setup.
- The 'rules' block is a deterministic trend-following baseline. You may agree or disagree, but justify it with packet fields.
- When evidence is weak or mixed, prefer HOLD or SKIP. Doing nothing is a valid decision.
- conviction: integer 1 (weak) to 5 (strong).

Reply with ONE JSON object and nothing else, with this shape:
{{"schema_version":"fund-shadow-pm-decision-v1","decisions":[{{"symbol":"XXX","action":"BUY","conviction":3,"reason":"..."}}],"summary":"...","watchlist":[{{"symbol":"XXX","reason":"..."}}]}}
Write 'reason' and 'summary' in Spanish (rioplatense), max 300 characters each, citing the packet fields you used.
Add at most 5 watchlist symbols that you are not buying now."""


class _Lenient(BaseModel):
    model_config = ConfigDict(extra="ignore", frozen=True)


class Decision(_Lenient):
    symbol: str = Field(pattern=SYMBOL_PATTERN)
    action: str = Field(pattern=r"^(BUY|SELL|HOLD|SKIP)$")
    conviction: int = Field(default=3, ge=1, le=5)
    reason: str = Field(default="", max_length=600)


class WatchPick(_Lenient):
    symbol: str = Field(pattern=SYMBOL_PATTERN)
    reason: str = Field(default="", max_length=600)


class PMDecision(_Lenient):
    schema_version: str = DECISION_VERSION
    decisions: list[Decision] = Field(default_factory=list, max_length=80)
    summary: str = Field(default="", max_length=3000)
    watchlist: list[WatchPick] = Field(default_factory=list, max_length=10)


def prompt_hash() -> str:
    return hashlib.sha256((PM_PROMPT_VERSION + SYSTEM_PROMPT).encode()).hexdigest()


def _ser(v):
    if isinstance(v, Decimal):
        return pkey(v)
    if isinstance(v, dict):
        return {k: _ser(x) for k, x in v.items()}
    if isinstance(v, list):
        return [_ser(x) for x in v]
    return v


# ---------------------------------------------------------------- paquete PIT
def pm_universe(engine, now: datetime) -> tuple[list[str], dict[str, dict], str | None]:
    """Universo del PM: lista fija + top del analista de Gemas (última corrida con datos <= ahora)."""
    from .gems import latest_cards
    cfg = engine.cfg
    run_id, top, cards = latest_cards(engine.store, now.astimezone(NY).date().isoformat())
    extra = top if cfg.gems.feed_pm else []
    return list(dict.fromkeys(cfg.pm.universe + extra)), cards, run_id


def build_packet(engine, acc: str, now: datetime) -> dict:
    from .gems import compact
    from .technical import load_for_engine, view_for
    from .xdesk import news_for
    cfg, pmc, st = engine.cfg, engine.cfg.pm.for_account(acc), engine.store
    debates = load_for_engine(engine) if cfg.technical.feed_pm else []
    today = now.astimezone(NY).date()
    held = {p.symbol: p for p in st.open_positions(acc)
            if p.sleeve == "SAT" and not (cfg.park_idle_cash and p.symbol == cfg.core_symbol)}
    universe, cards, gems_run = pm_universe(engine, now)
    universe = [u for u in universe if not (cfg.park_idle_cash and u == cfg.core_symbol)]
    symbols = list(dict.fromkeys(universe + sorted(held)))
    cands, positions = [], []
    for s in symbols:
        f = compute_features(st, s, now, cfg.core_symbol)
        pos = held.get(s)
        cur = st.current_stop(pos.position_id) if pos else None
        rv = rule_view(f, pmc, pos is not None, cur)
        z = watch_zone(f) if f else None
        if z:
            rv["watch_zone"] = [str(z[0]), str(z[1])]
        qt, _ = engine._info(s)
        cand = {"symbol": s, "held": pos is not None, "asset_type": qt, "features": _ser(f or {}), "rules": rv}
        if s in cards:
            cand["fundamentals"] = compact(cards[s])
        news = news_for(st, s, now, cfg.x.news_window_days)
        if news:
            cand["news"] = news
        tv = view_for(debates, s, today, cfg.technical.max_age_days) if debates else None
        if tv:
            cand["technical"] = tv
        cands.append(cand)
        if pos:
            consumed = st.consumed_targets(pos.position_id)
            nxt = [t for t in st.current_targets(pos.position_id) if pkey(t["price"]) not in consumed]
            close = f["close"] if f else None
            positions.append(_ser({
                "symbol": s, "shares": pos.shares, "avg_cost": pos.avg_cost.quantize(Decimal("0.0001")),
                "close": close, "pnl_pct": (close / pos.avg_cost - 1).quantize(Decimal("0.0001"))
                if close and pos.avg_cost > EPS else None,
                "stop": cur, "next_target": nxt[0]["price"] if nxt else None, "opened": pos.opened}))
    return {
        "schema_version": PACKET_VERSION, "account_id": acc, "asof": iso(now), "fictitious": True,
        "macro_state": "NORMAL",  # placeholder hasta que exista el agente Macro
        "gems_run": gems_run,
        "constraints": _ser({"risk_per_position_pct": cfg.risk_per_position_pct,
                             "max_new_positions_this_week": pmc.max_new_positions_per_week,
                             "stop_atr_mult": pmc.stop_atr_mult, "trailing_atr_mult": pmc.trailing_atr_mult,
                             "targets_r": [t.model_dump() for t in pmc.targets_r]}),
        "account": _ser({"nav": engine.nav_at(acc, now).quantize(Decimal("0.01")),
                         "satellite_cash_available": engine.sat_spendable(acc, now).quantize(Decimal("0.01")),
                         "idle_cash_parked_in": cfg.core_symbol if cfg.park_idle_cash else None,
                         "open_positions": len(held)}),
        "positions": positions,
        "candidates": cands,
    }


def packet_hash(packet: dict) -> str:
    return hashlib.sha256(json.dumps(packet, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


# ---------------------------------------------------------------- decisiones
def rules_decisions(packet: dict, max_new: int) -> PMDecision:
    decs, cands = [], packet["candidates"]
    for c in cands:
        if c["held"] and c["rules"].get("exit_signal"):
            f = c["features"]
            decs.append(Decision(symbol=c["symbol"], action="SELL", conviction=3,
                                 reason=f"Regla: cierre {f['close']} debajo de SMA50 {f['sma50']}"))
    elig = [c for c in cands if c["rules"].get("buy_eligible") and c["rules"].get("tradable")]
    elig.sort(key=lambda c: (-Decimal(c["features"]["rs60"]), c["symbol"]))
    for c in elig[:max_new]:
        f = c["features"]
        decs.append(Decision(symbol=c["symbol"], action="BUY", conviction=3,
                             reason=f"Regla: SMA20>SMA50, cierre>SMA50, RS60 {f['rs60']}, "
                                    f"dist. SMA20 {f.get('dist_sma20_atr')} ATR"))
    watch = [WatchPick(symbol=c["symbol"], reason="Regla: elegible, fuera del cupo semanal") for c in elig[max_new:max_new + 3]]
    return PMDecision(decisions=decs, summary=f"PM de reglas: {len(elig)} elegibles, cupo {max_new}.", watchlist=watch)


def parse_decision(content: str) -> PMDecision:
    txt = content.strip()
    txt = re.sub(r"^```(?:json)?\s*|\s*```$", "", txt)
    i, j = txt.find("{"), txt.rfind("}")
    if i < 0 or j < i:
        raise ValueError("INVALID_JSON")
    try:
        data = json.loads(txt[i:j + 1])
    except json.JSONDecodeError as exc:
        raise ValueError("INVALID_JSON") from exc
    for d in data.get("decisions", []) if isinstance(data, dict) else []:
        if isinstance(d, dict) and isinstance(d.get("symbol"), str):
            d["symbol"] = d["symbol"].strip().upper()
            if isinstance(d.get("action"), str):
                d["action"] = d["action"].strip().upper()
    try:
        return PMDecision.model_validate(data)
    except Exception as exc:
        raise ValueError("INVALID_SCHEMA") from exc


def plan_from_decisions(engine, acc: str, packet: dict, dec: PMDecision, now: datetime, source: str,
                        plan_id: str) -> tuple[dict, list[str]]:
    pmc = engine.cfg.pm.for_account(acc)
    by = {c["symbol"]: c for c in packet["candidates"]}
    notes, actions, selling, seen = [], [], set(), set()
    for d in dec.decisions:
        if d.action != "SELL":
            continue
        c = by.get(d.symbol)
        if not c or not c["held"]:
            notes.append(f"SELL {d.symbol} descartada: no está en cartera")
            continue
        selling.add(d.symbol)
        actions.append({"type": "SELL", "symbol": d.symbol, "sell_all": True,
                        "reason": f"[{source}] c{d.conviction}: {d.reason or 'sin motivo'}"[:600]})
    new = 0
    for d in sorted((x for x in dec.decisions if x.action == "BUY"), key=lambda x: -x.conviction):
        c = by.get(d.symbol)
        if not c:
            notes.append(f"BUY {d.symbol} descartada: fuera del paquete")
            continue
        if d.symbol in seen or d.symbol in selling:
            notes.append(f"BUY {d.symbol} descartada: duplicada o en venta")
            continue
        rv = c["rules"]
        if not rv.get("tradable") or "proposed_stop" not in rv:
            notes.append(f"BUY {d.symbol} descartada: datos insuficientes")
            continue
        seen.add(d.symbol)
        reason = f"[{source}] c{d.conviction}: {d.reason or 'sin motivo'}"[:600]
        if c["held"]:
            actions.append({"type": "BUY", "symbol": d.symbol, "reason": reason})  # suma: hereda el stop vigente
            continue
        if new >= pmc.max_new_positions_per_week:
            notes.append(f"BUY {d.symbol} descartada: cupo de {pmc.max_new_positions_per_week} nuevas posiciones")
            continue
        new += 1
        actions.append({"type": "BUY", "symbol": d.symbol, "stop_price": rv["proposed_stop"],
                        "targets": rv["proposed_targets"], "reason": reason})
    for c in packet["candidates"]:
        if c["held"] and c["symbol"] not in selling and c["rules"].get("trail_stop"):
            actions.append({"type": "RAISE_STOP", "symbol": c["symbol"], "stop_price": c["rules"]["trail_stop"],
                            "reason": f"Mantenimiento de riesgo: trailing {pkey(pmc.trailing_atr_mult)}×ATR"})
    watch = []
    for w in dec.watchlist[:5]:
        c = by.get(w.symbol)
        z = c and c["rules"].get("watch_zone")
        if z and not c["held"]:
            watch.append({"symbol": w.symbol, "zone_low": z[0], "zone_high": z[1],
                          "reason": (w.reason or "vigilancia")[:600] if len(w.reason or "") >= 3 else "vigilancia"})
    plan = {"schema_version": "fund-shadow-plan-v1", "plan_id": plan_id, "account_id": acc,
            "created_at": now.isoformat(), "source_agent": source, "summary": dec.summary[:4000],
            "actions": actions, "watchlist": watch}
    return plan, notes


# ---------------------------------------------------------------- corrida semanal
def run_pm(engine, acc: str, now: datetime | None = None, transport: Transport | None = None) -> dict:
    now = now or engine.clock()
    cfg, st = engine.cfg, engine.store
    mode, pmc = cfg.pm.assignments.get(acc), cfg.pm.for_account(acc)
    if mode is None or st.account_row(acc) is None:
        return {"account_id": acc, "status": "NO_ASSIGNMENT"}
    plan_id = f"{iso_week_key(now.astimezone(NY).date())}-{acc}-pm"
    if st.q("SELECT 1 FROM plans WHERE plan_id=?", (plan_id,)):
        return {"account_id": acc, "status": "ALREADY_APPLIED", "plan_id": plan_id}
    held = [p.symbol for p in st.open_positions(acc)
            if p.sleeve == "SAT" and not (cfg.park_idle_cash and p.symbol == cfg.core_symbol)]
    universe, _, _ = pm_universe(engine, now)
    engine.sync(list(dict.fromkeys(universe + held + [cfg.core_symbol])), now.astimezone(NY).date())
    packet = build_packet(engine, acc, now)
    llm_res: LLMResult | None = None
    if mode == "rules":
        dec, status, source = rules_decisions(packet, pmc.max_new_positions_per_week), "VALID", "pm_rules"
    else:
        sys_msg = SYSTEM_PROMPT.format(risk=pkey(cfg.risk_per_position_pct), max_new=pmc.max_new_positions_per_week)
        messages = [{"role": "system", "content": sys_msg},
                    {"role": "user", "content": "PACKET:\n" + json.dumps(packet, sort_keys=True, ensure_ascii=False)}]
        llm_res = call_llm(transport or HttpTransport(), messages, cfg.pm.llm)
        status, dec, source = llm_res.status, None, "pm_llm"
        if llm_res.status == "VALID":
            try:
                dec = parse_decision(llm_res.content)
            except ValueError as exc:
                status = str(exc)
        if dec is None:
            source = "risk_keeper"
            dec = PMDecision(summary=f"PM LLM sin decisión válida ({status}): esta semana sólo mantenimiento de riesgo.")
    plan, notes = plan_from_decisions(engine, acc, packet, dec, now, source, plan_id)
    applied = engine.apply_plan(plan)
    st.x("INSERT INTO agent_runs (ts, account_id, agent, mode, prompt_version, prompt_hash, packet_hash, packet_json, "
         "provider, model_requested, model_resolved, status, finish_reason, attempts, tokens_in, tokens_out, "
         "elapsed_ms, response_raw, decisions_json, notes_json, plan_id, error) "
         "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
         (iso(now), acc, "pm", mode, PM_PROMPT_VERSION if mode == "llm" else None,
          prompt_hash() if mode == "llm" else None, packet_hash(packet),
          json.dumps(packet, sort_keys=True, ensure_ascii=False),
          cfg.pm.llm.provider if llm_res else None, cfg.pm.llm.model if llm_res else None,
          llm_res.model_resolved if llm_res else None, status, llm_res.finish_reason if llm_res else None,
          llm_res.attempts if llm_res else 0, llm_res.tokens_in if llm_res else None,
          llm_res.tokens_out if llm_res else None, llm_res.elapsed_ms if llm_res else None,
          (llm_res.content or "")[:20000] if llm_res else None, dec.model_dump_json(), json.dumps(notes,
                                                                                               ensure_ascii=False),
          plan_id, llm_res.error if llm_res else None))
    return {"account_id": acc, "mode": mode, "status": status, "plan_id": plan_id, "notes": notes, "apply": applied}


def format_pm(results: list[dict]) -> str:
    lines = ["PM semanal · CARTERA FICTICIA"]
    for r in results:
        if r["status"] in ("NO_ASSIGNMENT",):
            continue
        if r["status"] == "ALREADY_APPLIED":
            lines.append(f"- {r['account_id']}: plan de la semana ya aplicado")
            continue
        acts = r["apply"].get("actions", [])
        ok = [f"{a['type']} {a['symbol']}" for a in acts if a["status"] == "ACCEPTED"]
        bad = [f"{a['type']} {a['symbol']} ({', '.join(a['reasons'])})" for a in acts if a["status"] == "REJECTED"]
        head = f"- {r['account_id']} [{r['mode']}{'' if r['status'] == 'VALID' else ' · ' + r['status']}]"
        lines.append(f"{head}: {', '.join(ok) or 'sin acciones'}")
        if bad:
            lines.append(f"  rechazadas por reglas: {'; '.join(bad)}")
        if r["notes"]:
            lines.append(f"  descartadas: {'; '.join(r['notes'])}")
    return "\n".join(lines)


__all__ = ["run_pm", "format_pm", "build_packet", "rules_decisions", "parse_decision", "PMDecision"]
