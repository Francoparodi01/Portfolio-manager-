"""PM semanal: reglas (control) y LLM con transporte falso. Sin red."""
from __future__ import annotations

import json
import math
from datetime import date, datetime, timedelta
from decimal import Decimal

import pytest

from src.fund_shadow.config import FundConfig
from src.fund_shadow.engine import FundEngine
from src.fund_shadow.features import compute_features
from src.fund_shadow.llm import HttpTransport
from src.fund_shadow.models import NY, AssetInfo, Bar, D
from src.fund_shadow.pm import parse_decision, run_pm
from src.fund_shadow.prices import StaticPriceProvider
from src.fund_shadow.store import Store

MON = date(2026, 11, 30)


def sessions(start: date, end: date) -> list[date]:
    out, d = [], start
    while d <= end:
        if d.weekday() < 5:
            out.append(d)
        d += timedelta(days=1)
    return out


DAYS = sessions(date(2026, 7, 1), date(2026, 12, 31))


def series(symbol: str, base: float, growth: float, start_i: int = 0, shock: dict | None = None) -> list[Bar]:
    out, prev = [], base
    for i, d in enumerate(DAYS):
        c = base * (1 + growth) ** i * (1 + 0.03 * math.sin(i * 1.7))
        if shock and i >= shock["from"]:
            c = c * shock["mult"]
        o = prev
        out.append(Bar(symbol, d, D(round(o, 4)), D(round(max(o, c) * 1.005, 4)), D(round(min(o, c) * 0.995, 4)),
                       D(round(c, 4))))
        prev = c
    return out


INFO = {s: AssetInfo(s, "EQUITY", s) for s in ["NVDA", "AMD", "VRT"]} | {"SPY": AssetInfo("SPY", "ETF", "SPDR")}


class Clock:
    def __init__(self):
        self.now = datetime(2026, 11, 30, 7, 0, tzinfo=NY)

    def __call__(self):
        return self.now

    def at(self, d: date, hh=18, mm=0):
        self.now = datetime(d.year, d.month, d.day, hh, mm, tzinfo=NY)
        return self.now


class FakeTransport:
    def __init__(self, *responses):
        self.responses = list(responses)
        self.calls = []

    def complete(self, messages, cfg):
        self.calls.append(messages)
        r = self.responses.pop(0) if len(self.responses) > 1 else self.responses[0]
        return {"content": r.get("content"), "finish_reason": r.get("finish_reason", "stop"), "model": cfg.model,
                "tokens_in": 1000, "tokens_out": 200, "raw": {}}


def build(tmp_path, bars=None, **pm_over):
    bars = bars or {"SPY": series("SPY", 600, 0.0003), "NVDA": series("NVDA", 100, 0.0025),
                    "AMD": series("AMD", 150, -0.003), "VRT": series("VRT", 90, 0.002)}
    cfg = FundConfig.model_validate({
        "db_path": str(tmp_path / "output" / "fs.sqlite3"), "start_date": MON.isoformat(), "slippage_pct": "0",
        "accounts": [{"account_id": "BENCH_SPY", "core_pct": "100"}, {"account_id": "RULES_100", "core_pct": "0"},
                     {"account_id": "AGENTS_100", "core_pct": "0"}],
        "pm": {"universe": ["NVDA", "AMD", "VRT"], "assignments": {"RULES_100": "rules", "AGENTS_100": "llm"},
               **pm_over},
    })
    clock = Clock()
    eng = FundEngine(cfg, Store(cfg.db_path), StaticPriceProvider(bars, {}, dict(INFO)), clock)
    eng.init_accounts()
    clock.at(MON)
    eng.run()
    clock.at(MON, 18, 15)
    return eng, clock


def llm_reply(decisions, watchlist=None, summary="ok"):
    return {"content": json.dumps({"schema_version": "fund-shadow-pm-decision-v1", "decisions": decisions,
                                   "summary": summary, "watchlist": watchlist or []})}


def orders(eng, acc):
    return eng.store.q("SELECT * FROM orders WHERE account_id=? AND plan_id IS NOT NULL ORDER BY order_id", (acc,))


# ---------------------------------------------------------------- features
def test_features_values_and_pit(tmp_path):
    eng, clock = build(tmp_path)
    eng.sync(["NVDA", "SPY"])
    f = compute_features(eng.store, "NVDA", clock.now, "SPY")
    closes = [b.close for b in eng.store.bars_between("NVDA", MON - timedelta(days=60), MON)]
    assert f["asof_session"] == MON.isoformat()
    assert f["sma20"] == (sum(closes[-20:]) / 20).quantize(Decimal("0.0001"))
    assert f["rs60"] > 0 and f["bars"] >= 60
    f_mid = compute_features(eng.store, "NVDA", datetime(2026, 11, 30, 15, 0, tzinfo=NY), "SPY")
    assert f_mid["asof_session"] < MON.isoformat()  # en rueda, la vela del día no cuenta


# ---------------------------------------------------------------- PM de reglas
def test_rules_pm_buys_trend_with_atr_stop(tmp_path):
    eng, clock = build(tmp_path)
    r = run_pm(eng, "RULES_100")
    assert r["status"] == "VALID" and r["apply"]["status"] == "APPLIED"
    syms = {o["symbol"]: o for o in orders(eng, "RULES_100")}
    assert "NVDA" in syms and "AMD" not in syms  # AMD en baja: bloqueada por reglas
    f = compute_features(eng.store, "NVDA", clock.now, "SPY")
    expected = (f["close"] - 2 * f["atr14"]).quantize(Decimal("0.01"), rounding="ROUND_DOWN")
    assert D(syms["NVDA"]["stop_price"]) == expected
    assert syms["NVDA"]["gate_result"] == "ACCEPTED"
    clock.at(MON + timedelta(days=1))
    eng.run()
    pos = [p for p in eng.store.open_positions("RULES_100") if p.symbol == "NVDA"][0]
    assert eng.store.current_stop(pos.position_id) == expected


def test_pm_is_idempotent_per_week(tmp_path):
    eng, _ = build(tmp_path)
    t = FakeTransport(llm_reply([]))
    assert run_pm(eng, "AGENTS_100", transport=t)["status"] == "VALID"
    assert run_pm(eng, "AGENTS_100", transport=t)["status"] == "ALREADY_APPLIED"
    assert len(t.calls) == 1


def test_trailing_stop_raised_next_week(tmp_path):
    eng, clock = build(tmp_path)
    run_pm(eng, "RULES_100")
    raises = []
    for k in range(1, 5):  # el trailing (2,5 ATR) sólo supera al stop inicial (2 ATR) cuando el precio sube
        d = MON + timedelta(days=7 * k)
        clock.at(d)
        eng.run()
        clock.at(d, 18, 15)
        r = run_pm(eng, "RULES_100")
        raises += [a for a in r["apply"]["actions"] if a["type"] == "RAISE_STOP"]
    assert raises and all(a["status"] == "ACCEPTED" for a in raises)
    stops = eng.store.q("SELECT position_id, kind, stop_price FROM stops WHERE account_id='RULES_100' ORDER BY id")
    last = {}
    for s in stops:
        assert s["position_id"] not in last or D(s["stop_price"]) >= last[s["position_id"]]
        last[s["position_id"]] = D(s["stop_price"])


def test_rules_exit_signal_and_sell_decision():
    from src.fund_shadow.config import PMConfig
    from src.fund_shadow.features import rule_view
    from src.fund_shadow.pm import _ser, rules_decisions
    f = {"bars": 100, "close": D("95"), "sma20": D("99"), "sma50": D("100"), "atr14": D("2"), "rs60": D("0.01"),
         "dist_sma20_atr": D("-2")}
    rv = rule_view(f, PMConfig(), held=True, current_stop=D("90"))
    assert rv["exit_signal"] is True and rv["exit_reason"] == "QUIEBRE_SMA50"
    assert rv["proposed_stop"] == "91.00" and "trail_stop" not in rv  # 95 - 2,5*2 = 90: no supera el stop vigente
    packet = {"candidates": [{"symbol": "NVDA", "held": True, "features": _ser(f), "rules": rv}]}
    dec = rules_decisions(packet, max_new=2)
    assert [(d.symbol, d.action) for d in dec.decisions] == [("NVDA", "SELL")]


# ---------------------------------------------------------------- PM LLM
def test_llm_cannot_set_prices_or_size(tmp_path):
    eng, clock = build(tmp_path)
    t = FakeTransport(llm_reply([{"symbol": "nvda", "action": "buy", "conviction": 4, "reason": "tendencia",
                                  "stop_price": 1, "amount_usd": 999, "limit_price": 2}]))
    r = run_pm(eng, "AGENTS_100", transport=t)
    o = orders(eng, "AGENTS_100")[0]
    f = compute_features(eng.store, "NVDA", clock.now, "SPY")
    assert r["status"] == "VALID" and o["symbol"] == "NVDA" and o["order_type"] == "MARKET"
    assert D(o["stop_price"]) == (f["close"] - 2 * f["atr14"]).quantize(Decimal("0.01"), rounding="ROUND_DOWN")
    assert D(o["amount_usd"]) < 50  # dimensionado por riesgo, no por el LLM
    packet = json.loads(t.calls[0][1]["content"].split("PACKET:\n", 1)[1])
    assert packet["fictitious"] is True and {c["symbol"] for c in packet["candidates"]} == {"NVDA", "AMD", "VRT"}


def test_llm_drops_invalid_and_caps_new_positions(tmp_path):
    eng, _ = build(tmp_path)
    t = FakeTransport(llm_reply([
        {"symbol": "ZZZZ", "action": "BUY", "conviction": 5, "reason": "inventado"},
        {"symbol": "AMD", "action": "SELL", "conviction": 5, "reason": "no la tengo"},
        {"symbol": "NVDA", "action": "BUY", "conviction": 2, "reason": "a"},
        {"symbol": "VRT", "action": "BUY", "conviction": 5, "reason": "b"},
        {"symbol": "AMD", "action": "BUY", "conviction": 4, "reason": "contra la regla"},
    ], watchlist=[{"symbol": "NVDA", "reason": "pullback"}]))
    r = run_pm(eng, "AGENTS_100", transport=t)
    bought = sorted(o["symbol"] for o in orders(eng, "AGENTS_100"))
    assert bought == ["AMD", "VRT"]  # cupo 2, por convicción; el LLM puede contradecir la regla
    notes = " | ".join(r["notes"])
    assert "ZZZZ" in notes and "SELL AMD" in notes and "BUY NVDA descartada: cupo" in notes
    wl = json.loads(eng.store.q("SELECT raw_json FROM plans WHERE account_id='AGENTS_100'")[0][0])["watchlist"]
    assert wl[0]["symbol"] == "NVDA" and D(wl[0]["zone_low"]) < D(wl[0]["zone_high"])


@pytest.mark.parametrize("reply,status", [
    ({"content": "{\"decisions\": [", "finish_reason": "length"}, "INVALID_TRUNCATED"),
    ({"content": None}, "INVALID_EMPTY"),
    ({"content": "no es json"}, "INVALID_JSON"),
    ({"content": json.dumps({"decisions": [{"symbol": "NVDA", "action": "YOLO"}]})}, "INVALID_SCHEMA"),
])
def test_llm_failures_fall_back_to_risk_keeper(tmp_path, reply, status):
    eng, _ = build(tmp_path)
    r = run_pm(eng, "AGENTS_100", transport=FakeTransport(reply))
    assert r["status"] == status
    assert not orders(eng, "AGENTS_100")
    run = eng.store.q("SELECT * FROM agent_runs WHERE account_id='AGENTS_100'")[0]
    assert run["status"] == status and run["plan_id"] == r["plan_id"]
    src = eng.store.q("SELECT source_agent FROM plans WHERE account_id='AGENTS_100'")[0][0]
    assert src == "risk_keeper"


def test_truncated_response_with_valid_json_is_rejected(tmp_path):
    eng, _ = build(tmp_path)
    reply = llm_reply([{"symbol": "NVDA", "action": "BUY", "conviction": 5, "reason": "x"}]) | {"finish_reason": "length"}
    r = run_pm(eng, "AGENTS_100", transport=FakeTransport(reply))
    assert r["status"] == "INVALID_TRUNCATED" and not orders(eng, "AGENTS_100")


def test_no_api_key_does_not_call_network(tmp_path, monkeypatch):
    monkeypatch.delenv("OPENROUTER_API_KEY", raising=False)
    monkeypatch.delenv("openrouter", raising=False)
    monkeypatch.setattr(HttpTransport, "_post", staticmethod(lambda *a, **k: pytest.fail("no debería llamar")))
    eng, _ = build(tmp_path)
    assert run_pm(eng, "AGENTS_100")["status"] == "NO_API_KEY"


def test_api_key_never_persisted(tmp_path, monkeypatch):
    monkeypatch.setenv("OPENROUTER_API_KEY", "sk-or-secreto-123")
    seen = {}

    def fake_post(url, body, timeout, headers):
        seen.update(headers)
        return {"model": "nvidia/nemotron-3.5-super-vl:free", "usage": {"prompt_tokens": 10, "completion_tokens": 5},
                "choices": [{"finish_reason": "stop", "message": {"content": llm_reply([])["content"]}}]}

    monkeypatch.setattr(HttpTransport, "_post", staticmethod(fake_post))
    eng, _ = build(tmp_path)
    assert run_pm(eng, "AGENTS_100")["status"] == "VALID"
    assert seen["Authorization"] == "Bearer sk-or-secreto-123"
    dump = "\n".join(eng.store.conn.iterdump())
    assert "sk-or-secreto" not in dump


def test_paid_models_blocked_by_config():
    with pytest.raises(ValueError, match=":free"):
        FundConfig.model_validate({"start_date": "2026-11-30", "accounts": [{"account_id": "BENCH_SPY",
                                                                             "core_pct": "100"}],
                                   "pm": {"llm": {"model": "openai/gpt-5"}}})


def test_parse_decision_tolerates_fences_and_case():
    d = parse_decision("```json\n{\"decisions\":[{\"symbol\":\" vrt \",\"action\":\"hold\"}]}\n```")
    assert d.decisions[0].symbol == "VRT" and d.decisions[0].action == "HOLD"


def test_lowercase_openrouter_env_is_accepted(tmp_path, monkeypatch):
    monkeypatch.delenv("OPENROUTER_API_KEY", raising=False)
    monkeypatch.setenv("openrouter", "sk-or-minuscula")
    seen = {}

    def fake_post(url, body, timeout, headers):
        seen.update(headers)
        return {"model": "m", "choices": [{"finish_reason": "stop", "message": {"content": llm_reply([])["content"]}}]}

    monkeypatch.setattr(HttpTransport, "_post", staticmethod(fake_post))
    eng, _ = build(tmp_path)
    assert run_pm(eng, "AGENTS_100")["status"] == "VALID" and seen["Authorization"] == "Bearer sk-or-minuscula"


# ---------------------------------------------------------------- parámetros por cuenta (variante hacia adelante)
def test_account_override_widens_stop_only_for_that_account(tmp_path):
    from src.fund_shadow.pm import build_packet
    eng, clock = build(tmp_path, assignments={"RULES_100": "rules", "AGENTS_100": "rules"},
                       account_overrides={"AGENTS_100": {"stop_atr_mult": "3", "trailing_atr_mult": "3.5"}})
    eng.sync(["NVDA", "AMD", "VRT", "SPY"])
    base = build_packet(eng, "RULES_100", clock.now)
    wide = build_packet(eng, "AGENTS_100", clock.now)
    assert base["constraints"]["stop_atr_mult"] == "2" and wide["constraints"]["stop_atr_mult"] == "3"
    assert wide["constraints"]["trailing_atr_mult"] == "3.5"
    b = {c["symbol"]: c["rules"] for c in base["candidates"]}["NVDA"]
    w = {c["symbol"]: c["rules"] for c in wide["candidates"]}["NVDA"]
    assert Decimal(w["proposed_stop"]) < Decimal(b["proposed_stop"])
    assert eng.cfg.pm.for_account("RULES_100") is eng.cfg.pm


def test_account_override_requires_assigned_account():
    with pytest.raises(ValueError, match="sin PM asignado"):
        FundConfig.model_validate({"pm": {"assignments": {"RULES_100": "rules"},
                                          "account_overrides": {"OTRA": {"stop_atr_mult": "3"}}}})


def test_shipped_config_has_stop3_forward_account():
    from pathlib import Path
    cfg = FundConfig.model_validate(json.loads(
        (Path(__file__).resolve().parents[1] / "config/fund_shadow.json").read_text(encoding="utf-8")))
    acc = {a.account_id: a for a in cfg.accounts}
    assert acc["RULES_STOP3"].core_pct == 0 and cfg.pm.assignments["RULES_STOP3"] == "rules"
    pmc = cfg.pm.for_account("RULES_STOP3")
    assert (pmc.stop_atr_mult, pmc.trailing_atr_mult) == (Decimal("3"), Decimal("3.5"))
    assert pmc.max_new_positions_per_week == cfg.pm.max_new_positions_per_week
