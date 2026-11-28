"""Analista de Gemas: empresas con buenos fundamentals que el mercado castigó de más.

Todo lo numérico es determinista y PIT:
  - fundamentals desde XBRL de la SEC con `filed` <= fecha de decisión;
  - precio, caída desde el máximo de 52 semanas y zona de compra desde velas finales.
El "por qué cayó" sale de los datos (caída propia vs mercado, desaceleración, márgenes,
compresión de múltiplo). Las causas por noticias quedan para el analista de noticias/X.
La redacción por LLM (qué hace la empresa, lectura) es opcional y va marcada como generada.
"""
from __future__ import annotations

import hashlib
import json
from datetime import datetime, timedelta
from decimal import Decimal

from .cronista import fmt_pct, fmt_usd
from .features import compute_features
from .llm import HttpTransport, call_llm
from .models import NY, bar_is_final, iso, iso_week_key
from .pm import _ser
from .sec import SecSource, SecUnavailable
from .fundamentals import fundamentals, valuation

GEMS_VERSION = "fund-shadow-gems-v1"
WRITER_PROMPT_VERSION = "fund-shadow-gems-writer-v1"
WRITER_PROMPT = """You write short stock cards for a FICTITIOUS paper-trading fund. Use the JSON card provided.
Return ONE JSON object: {"que_hace": "...", "lectura": "..."} in Spanish (rioplatense).
- que_hace: 1-2 sentences on what the company does. You may use general, stable knowledge of the business,
  but do not mention recent news, prices or numbers that are not in the card.
- lectura: 2-3 sentences interpreting ONLY the card's numbers (growth, margins, debt, valuation, drawdown).
No recommendations. No prose outside the JSON."""


def fx(v, dec: int = 1) -> str:
    return f"{float(v):.{dec}f}".replace(".", ",")


def _price_stats(store, symbol: str, now: datetime) -> dict:
    d = now.astimezone(NY).date()
    bars = [b for b in store.bars_between(symbol, d - timedelta(days=400), d) if bar_is_final(b.session_date, now)]
    if not bars:
        return {}
    closes = [b.close for b in bars]
    win = closes[-252:]
    hi = max(win)
    return {"price": closes[-1], "high_52w": hi, "drawdown_52w": closes[-1] / hi - 1,
            "price_year_ago": closes[-252] if len(closes) >= 252 else None, "sessions": len(closes),
            "full_year": len(closes) >= 252}


def screen(f: dict, v: dict, px: dict, cfg) -> list[str]:
    g = cfg.gems
    r = []
    if not f.get("revenue_ttm"):
        r.append("SIN_DATOS_SEC")
        return r
    if not px.get("price"):
        r.append("SIN_PRECIO")
        return r
    if not f.get("shares"):
        r.append("SIN_ACCIONES")
    if "DATOS_VIEJOS" in f.get("flags", []):
        r.append("DATOS_VIEJOS")
    gr = f.get("revenue_growth")
    if gr is None or gr < g.min_revenue_growth:
        r.append("CRECIMIENTO_BAJO")
    ni, fcf = f.get("net_income_ttm"), f.get("fcf_ttm")
    if not ((ni is not None and ni > 0) or (fcf is not None and fcf > 0)):
        r.append("SIN_RENTABILIDAD")
    nd = f.get("net_debt")
    if nd is not None and nd > 0:
        if fcf is None or fcf <= 0 or nd > g.max_net_debt_to_fcf * fcf:
            r.append("DEUDA_ALTA")
    if px.get("drawdown_52w") is None or px["drawdown_52w"] > g.min_drawdown:
        r.append("NO_CASTIGADA")
    return r


def diagnose(f: dict, v: dict, px: dict, spy: dict) -> list[str]:
    out = []
    dd, sdd = px.get("drawdown_52w"), spy.get("drawdown_52w")
    if dd is not None:
        own = dd - sdd if sdd is not None else None
        kind = ("caída propia, más fuerte que el mercado" if own is not None and own < Decimal("-0.10")
                else "en línea con el mercado")
        out.append(f"Está {fmt_pct(dd)} debajo de su máximo de 52 semanas (SPY {fmt_pct(sdd)}): {kind}.")
    g, gp = f.get("revenue_growth"), f.get("revenue_growth_prev_year")
    if g is not None and gp is not None:
        if g < gp - Decimal("0.10"):
            out.append(f"Las ventas desaceleran: crecían {fmt_pct(gp)} interanual y ahora {fmt_pct(g)}.")
        elif g > gp + Decimal("0.10"):
            out.append(f"Las ventas aceleran: de {fmt_pct(gp)} a {fmt_pct(g)} interanual.")
    gm, gmp = f.get("gross_margin"), f.get("gross_margin_prev")
    if gm is not None and gmp is not None and gm < gmp - Decimal("0.02"):
        out.append(f"El margen bruto baja de {fmt_pct(gmp, False)} a {fmt_pct(gm, False)}.")
    ni, nip = f.get("net_income_ttm"), f.get("net_income_ttm_prev")
    if ni is not None and nip is not None and nip > 0 and ni < nip:
        out.append(f"La ganancia de los últimos 12 meses cae de {fmt_usd(nip)} a {fmt_usd(ni)}.")
    ps, psy = v.get("ps"), v.get("ps_year_ago")
    if ps and psy and ps < psy * Decimal("0.7"):
        out.append(f"El múltiplo precio/ventas se comprimió de {fx(psy)} a {fx(ps)}: el mercado paga menos por cada "
                   "dólar de ventas.")
    out.append("Las causas por noticias (guidance, regulación, competencia) no están en estos datos.")
    return out


def risks(f: dict, v: dict) -> list[str]:
    r = []
    fcf, nd = f.get("fcf_ttm"), f.get("net_debt")
    if fcf is not None and fcf <= 0:
        r.append("Flujo de caja libre negativo en los últimos 12 meses.")
    if nd is not None and nd > 0 and fcf and fcf > 0:
        r.append(f"Deuda neta de {fmt_usd(nd)} ({fx(nd / fcf)} años de flujo libre).")
    if f.get("dilution_yoy") is not None and f["dilution_yoy"] > Decimal("0.05"):
        r.append(f"Dilución: acciones diluidas {fmt_pct(f['dilution_yoy'])} interanual.")
    if v.get("ps") and v["ps"] > 15:
        r.append(f"Valuación exigente: {fx(v['ps'])} veces ventas.")
    if v.get("pe") and v["pe"] > 60:
        r.append(f"Valuación exigente: {fx(v['pe'], 0)} veces ganancias.")
    if v.get("market_cap") and v["market_cap"] < 2_000_000_000:
        r.append("Capitalización chica (< USD 2.000 M): más volátil y menos líquida.")
    if "DATOS_VIEJOS" in f.get("flags", []):
        r.append("El último balance es viejo (más días que stale_after_days).")
    if "DEUDA_NO_INFORMADA" in f.get("flags", []):
        r.append("La deuda no aparece en los datos XBRL de la SEC: verificar en el balance.")
    return r


def _rank_scores(cards: list[dict]) -> None:
    """Puntaje = promedio de percentiles: crecimiento, rendimiento FCF, castigo, EV/ventas barato."""
    n = len(cards)
    if not n:
        return

    def pct(key, reverse=False, default=None):
        vals = sorted(((c["_n"].get(key) if c["_n"].get(key) is not None else default), i) for i, c in enumerate(cards))
        if reverse:
            vals = vals[::-1]
        out = {}
        for rank, (_, i) in enumerate(vals):
            out[i] = Decimal(rank) / max(n - 1, 1)
        return out

    g = pct("revenue_growth", default=Decimal(0))
    fy = pct("fcf_yield", default=Decimal(-1))
    dd = pct("drawdown_52w", reverse=True, default=Decimal(0))
    ev = pct("ev_sales", reverse=True, default=Decimal(999))
    for i, c in enumerate(cards):
        c["score"] = ((g[i] + fy[i] + dd[i] + ev[i]) / 4).quantize(Decimal("0.0001"))


def run_gems(engine, sec: SecSource, now: datetime | None = None, transport=None) -> dict:
    now = now or engine.clock()
    cfg, st = engine.cfg, engine.store
    asof = now.astimezone(NY).date()
    run_id = f"{iso_week_key(asof)}-gems"
    if st.q("SELECT 1 FROM gem_runs WHERE run_id=?", (run_id,)):
        return {"run_id": run_id, "status": "ALREADY_RUN"}
    syms = cfg.gems.universe
    engine.sync(syms + [cfg.core_symbol], asof, lookback_days=400)
    errors: dict[str, str] = {}
    try:
        tmap = sec.ticker_map()
    except SecUnavailable as exc:
        st.x("INSERT INTO gem_runs VALUES (?,?,?,?,?,?,?,?,?,?)",
             (run_id, iso(now), asof.isoformat(), GEMS_VERSION, "SEC_UNAVAILABLE", json.dumps(syms), 0, 0, "[]",
              json.dumps({"_sec": str(exc)})))
        return {"run_id": run_id, "status": "SEC_UNAVAILABLE", "error": str(exc)}
    spy = _price_stats(st, cfg.core_symbol, now)
    cards = []
    for s in syms:
        cik = tmap.get(s)
        if cik is None:
            errors[s] = "SIN_CIK"
            continue
        try:
            cf = sec.companyfacts(cik)
        except SecUnavailable as exc:
            errors[s] = str(exc)
            continue
        try:
            sub = sec.submissions(cik) or {}
        except SecUnavailable:
            sub = {}
        f = fundamentals(cf, asof, cfg.gems.stale_after_days)
        px = _price_stats(st, s, now)
        v = valuation(f, px.get("price"), px.get("price_year_ago"))
        tech = compute_features(st, s, now, cfg.core_symbol) or {}
        reasons = screen(f, v, px, cfg)
        zone = None
        if tech.get("low20") and tech.get("atr14"):
            zone = [tech["low20"].quantize(Decimal("0.01")), (tech["low20"] + tech["atr14"]).quantize(Decimal("0.01"))]
        numbers = {**{k: f.get(k) for k in ("revenue_ttm", "revenue_growth", "revenue_growth_prev_year",
                                             "net_income_ttm", "gross_margin", "operating_margin", "fcf_ttm", "cash",
                                             "debt", "net_debt", "shares", "dilution_yoy", "period_end")},
                   **{k: v.get(k) for k in ("price", "market_cap", "ps", "pe", "ev_sales", "fcf_yield", "ps_year_ago")},
                   "drawdown_52w": px.get("drawdown_52w"), "high_52w": px.get("high_52w")}
        cards.append({"symbol": s, "cik": cik, "name": sub.get("name") or f.get("entity"),
                      "sic": sub.get("sicDescription"), "passed": not reasons, "reasons": reasons,
                      "flags": f.get("flags", []), "_n": numbers, "zone": zone,
                      "why_down": diagnose(f, v, px, spy) if px else [],
                      "risks": risks(f, v)})
    passed = [c for c in cards if c["passed"]]
    _rank_scores(passed)
    passed.sort(key=lambda c: (-c["score"], c["symbol"]))
    for i, c in enumerate(passed):
        c["rank"] = i + 1
    top = [c["symbol"] for c in passed[:cfg.gems.top_n]]
    if cfg.gems.llm_writer and passed:
        _write_cards(engine, passed[:cfg.gems.top_n], now, transport)
    st.begin()
    try:
        for c in cards:
            body = _ser({k: v for k, v in c.items() if k != "_n"} | {"numbers": c["_n"]})
            raw = json.dumps(body, sort_keys=True, ensure_ascii=False)
            st.x("INSERT INTO gem_cards (run_id, asof, symbol, cik, passed, score, rank, reasons_json, card_json, "
                 "data_hash) VALUES (?,?,?,?,?,?,?,?,?,?)",
                 (run_id, asof.isoformat(), c["symbol"], c["cik"], int(c["passed"]),
                  str(c.get("score")) if c.get("score") is not None else None, c.get("rank"),
                  json.dumps(c["reasons"]), raw, hashlib.sha256(raw.encode()).hexdigest()))
        st.x("INSERT INTO gem_runs VALUES (?,?,?,?,?,?,?,?,?,?)",
             (run_id, iso(now), asof.isoformat(), GEMS_VERSION, "OK", json.dumps(syms), len(cards), len(passed),
              json.dumps(top), json.dumps(errors, ensure_ascii=False)))
        st.commit()
    except Exception:
        st.rollback()
        raise
    return {"run_id": run_id, "status": "OK", "analyzed": len(cards), "passed": len(passed), "top": top,
            "errors": errors}


def _write_cards(engine, cards: list[dict], now: datetime, transport) -> None:
    cfg = engine.cfg.pm.llm
    for c in cards:
        payload = _ser({k: v for k, v in c.items() if k not in ("_n",)} | {"numbers": c["_n"]})
        msgs = [{"role": "system", "content": WRITER_PROMPT},
                {"role": "user", "content": json.dumps(payload, ensure_ascii=False, sort_keys=True)}]
        res = call_llm(transport or HttpTransport(), msgs, cfg)
        text = None
        if res.status == "VALID":
            try:
                txt = res.content.strip()
                text = json.loads(txt[txt.find("{"):txt.rfind("}") + 1])
                text = {k: str(text.get(k, ""))[:600] for k in ("que_hace", "lectura")}
            except Exception:
                res.status = "INVALID_JSON"
        c["writer"] = {"status": res.status, "model": res.model_resolved or cfg.model,
                       "prompt": WRITER_PROMPT_VERSION, **(text or {}),
                       "nota": "texto generado por modelo: verificar"}


# ---------------------------------------------------------------- lectura para el PM y reporte
def latest_cards(store, asof_iso: str) -> tuple[str | None, list[str], dict[str, dict]]:
    r = store.q("SELECT * FROM gem_runs WHERE status='OK' AND asof<=? ORDER BY asof DESC, ts DESC LIMIT 1",
                (asof_iso,))
    if not r:
        return None, [], {}
    run = r[0]
    cards = {c["symbol"]: json.loads(c["card_json"]) for c in
             store.q("SELECT card_json, symbol FROM gem_cards WHERE run_id=?", (run["run_id"],))}
    return run["run_id"], json.loads(run["top_json"]), cards


def compact(card: dict) -> dict:
    n = card.get("numbers", {})
    keep = ("revenue_growth", "revenue_growth_prev_year", "gross_margin", "operating_margin", "fcf_yield", "pe",
            "ps", "ev_sales", "net_debt", "market_cap", "drawdown_52w", "period_end")
    return {"gem_passed": card.get("passed"), "gem_score": card.get("score"), "gem_rank": card.get("rank"),
            "gem_reasons": card.get("reasons"), **{k: n.get(k) for k in keep},
            "why_down": card.get("why_down", [])[:3], "risks": card.get("risks", [])[:3]}


def report_md(store, run_id: str) -> str:
    run = store.q("SELECT * FROM gem_runs WHERE run_id=?", (run_id,))[0]
    rows = store.q("SELECT * FROM gem_cards WHERE run_id=? ORDER BY passed DESC, rank, symbol", (run_id,))
    L = ["# Analista de Gemas — CARTERA FICTICIA", "",
         f"Corrida {run_id} · datos al {run['asof']} · {run['n_ok']} analizadas · {run['n_pass']} pasan el filtro", "",
         "Filtro: ventas TTM creciendo, rentable (ganancia o flujo libre > 0), deuda neta acotada y castigada desde "
         "su máximo de 52 semanas. Puntaje: promedio de percentiles de crecimiento, rendimiento FCF, castigo y "
         "EV/ventas barato.", ""]
    for r in rows:
        if not r["passed"]:
            continue
        c = json.loads(r["card_json"])
        n = c["numbers"]
        L += [f"## {r['rank']}. {c['symbol']} — {c.get('name') or ''}", "",
              f"{c.get('sic') or 'Sector SEC no disponible'} · puntaje {c.get('score')}", ""]
        if c.get("writer", {}).get("que_hace"):
            L += [f"**Qué hace** (generado, verificar): {c['writer']['que_hace']}", ""]

        def g(k, kind="pct", n=n):
            x = n.get(k)
            if x is None:
                return "n/d"
            x = Decimal(x)
            return fmt_pct(x) if kind == "pct" else fmt_usd(x) if kind == "usd" else fx(x)
        L += ["| Ventas TTM | Crec. | Crec. año previo | Margen bruto | Margen op. | FCF TTM | Deuda neta | "
              "P/E | P/S | EV/Ventas | Rend. FCF | Caída 52s |",
              "|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
              f"| {g('revenue_ttm', 'usd')} | {g('revenue_growth')} | {g('revenue_growth_prev_year')} | "
              f"{g('gross_margin')} | {g('operating_margin')} | {g('fcf_ttm', 'usd')} | {g('net_debt', 'usd')} | "
              f"{g('pe', 'x')} | {g('ps', 'x')} | {g('ev_sales', 'x')} | {g('fcf_yield')} | {g('drawdown_52w')} |", "",
              "**Por qué cayó (según los datos):**"] + [f"- {x}" for x in c["why_down"]]
        L += ["", "**Riesgos:**"] + ([f"- {x}" for x in c["risks"]] or ["- Ninguno marcado por los filtros."])
        if c.get("zone"):
            L += ["", f"**Zona de compra (técnica):** {fmt_usd(Decimal(c['zone'][0]))} – {fmt_usd(Decimal(c['zone'][1]))}"
                  " (mínimo de 20 ruedas a +1 ATR)."]
        if c.get("writer", {}).get("lectura"):
            L += ["", f"**Lectura** (generada, verificar): {c['writer']['lectura']}"]
        L.append("")
    counts: dict[str, int] = {}
    for r in rows:
        for x in json.loads(r["reasons_json"]):
            counts[x] = counts.get(x, 0) + 1
    L += ["## Descartadas", "", ", ".join(f"{k} {v}" for k, v in sorted(counts.items(), key=lambda z: -z[1]))
          or "ninguna", ""]
    errs = json.loads(run["errors_json"])
    if errs:
        L += ["## Sin datos de la SEC", "", ", ".join(f"{k} ({v})" for k, v in errs.items()), ""]
    L += ["_Simulación con dinero ficticio; no es una recomendación de inversión._", ""]
    return "\n".join(L)
