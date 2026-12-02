"""Auditoría de SELL y veto: ventanas, placebo, carteras, regla del contrato y discriminación del veto."""
from __future__ import annotations

from datetime import date
import importlib.util
from pathlib import Path
import sys

import numpy as np
import pandas as pd
import pytest

from src.analysis.audit_inference import difference_interval, mean_interval

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("sell_veto_t", ROOT / "scripts" / "sell_veto_audit.py")
A = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = A
spec.loader.exec_module(A)


def usd(t, at):
    return {"GGAL": None}.get(t, t)          # papel local sin subyacente → None


def prices_from(paths: dict[str, list[float]], start="2026-06-01") -> "A.Prices":
    idx = pd.bdate_range(start, periods=len(next(iter(paths.values()))))
    return A.Prices({k: pd.Series(v, index=idx) for k, v in paths.items()})


def test_window_return_follows_update_outcomes_convention():
    p = prices_from({"SPY": [100, 101, 102, 103, 104, 105, 106, 107, 108]})   # lunes 01/06 en adelante
    # Decisión el sábado 06/06: entrada = viernes 05/06 (105); salida = primer cierre ≥ 11/06 (jueves, 108).
    assert p.ret("SPY", date(2026, 6, 6), 5) == pytest.approx(108 / 104 - 1)
    assert p.ret("SPY", date(2026, 6, 1), 30) is None                          # sin salida todavía
    assert p.ret("NOPE", date(2026, 6, 1), 5) is None


def test_placebo_excludes_same_ticker_same_day_sales_spy_and_leveraged():
    hold = pd.DataFrame({"scraped_at": ["2026-06-01T15:00Z"] * 6, "ticker": ["AAA", "BBB", "CCC", "SPY", "TQQQ", "GGAL"],
                         "asset_type": ["CEDEAR"] * 6})
    sells = pd.DataFrame({"id": [1, 2], "decided_at": pd.to_datetime(["2026-06-01T17:00Z", "2026-06-01T18:00Z"]),
                          "date": ["2026-06-01", "2026-06-01"], "ticker": ["AAA", "BBB"], "decision_type": ["SELL_FULL"] * 2})
    p = prices_from({k: list(np.linspace(100, 110, 30)) for k in ("AAA", "BBB", "CCC", "SPY", "TQQQ")})
    ev = A.sell_events(sells, A.Holdings(hold), usd, p)
    assert list(ev["n_others"]) == [1, 1]                  # solo CCC: AAA y BBB se vendieron ese día
    assert ev["has_holdings"].all()


def test_portfolio_values_formulas():
    ev = pd.DataFrame({"r_x_5d": [-0.05], "r_spy_5d": [0.01], "r_others_5d": [0.02]})
    v = A.portfolio_values(ev, "5d", 0.0075)
    assert v["sell_cash"].iloc[0] == pytest.approx(0.05 - 0.0075)
    assert v["sell_spy"].iloc[0] == pytest.approx(0.01 + 0.05 - 0.015)
    assert v["select"].iloc[0] == pytest.approx(0.07)


def test_holdings_too_old_are_ignored():
    h = A.Holdings(pd.DataFrame({"scraped_at": ["2026-06-01T15:00Z"], "ticker": ["AAA"], "asset_type": ["CEDEAR"]}))
    assert h.at(pd.Timestamp("2026-06-03T15:00Z")) == {"AAA": "CEDEAR"}
    assert h.at(pd.Timestamp("2026-06-10T15:00Z")) is None
    assert h.at(pd.Timestamp("2026-05-30T15:00Z")) is None


def _events(n_dates: int, per_day: int, rx: float, seed: int = 1) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    days = pd.bdate_range("2026-12-03", periods=n_dates)
    rows = []
    for d in days:
        for k in range(per_day):
            rows.append({"decided_at": d + pd.Timedelta(hours=15 + k), "date": str(d.date()),
                         "r_x_5d": rx + rng.normal(0, 0.01), "r_spy_5d": 0.005 + rng.normal(0, 0.002),
                         "r_others_5d": 0.004 + rng.normal(0, 0.005),
                         "r_x_20d": rx + rng.normal(0, 0.02), "r_spy_20d": 0.01, "r_others_20d": 0.01})
    return pd.DataFrame(rows)


def test_contract_sample_first_k_rule():
    ev = _events(30, 3, -0.04)
    sample, prog = A.contract_sample(ev)
    assert prog["reached"] and len(sample) == 58 and sample["date"].nunique() == 20   # con 40 ventas hay 14 fechas: sigue hasta la 1.ª venta de la fecha 20
    small, prog2 = A.contract_sample(_events(10, 3, -0.04))
    assert small is None and not prog2["reached"]


def test_contract_verdicts():
    good, _ = A.contract_sample(_events(30, 3, -0.04))
    assert A.contract_verdict(good, mean_interval)["verdict"] == "APRUEBA"
    bad, _ = A.contract_sample(_events(30, 3, +0.06, seed=2))
    assert A.contract_verdict(bad, mean_interval)["verdict"] == "RECHAZA"


def test_veto_discrimination_sign_and_missed():
    rows = []
    for i, d in enumerate(pd.bdate_range("2026-06-01", periods=40)):
        rows.append({"id": i, "date": str(d.date()), "ticker": "OK", "sym": "OK", "side": "BUY", "blocked": False,
                     "block_reason": None, "r_x_5d": 0.02, "r_spy_5d": 0.01})
        reason = "riesgo" if i % 2 else "sin fondos"
        rows.append({"id": 100 + i, "date": str(d.date()), "ticker": "BAD", "sym": "BAD", "side": "BUY", "blocked": True,
                     "block_reason": reason, "block_category": A.classify(reason),
                     "r_x_5d": -0.03 if i < 36 else 0.05, "r_spy_5d": 0.01})
    vf = pd.DataFrame(rows)
    m = A.veto_metrics(vf, "5d", 0.0075, mean_interval, difference_interval, scope="todos")["BUY"]
    assert m["discrimination"]["estimate"] > 0 and m["discrimination"]["lower"] > 0
    assert m["missed_n"] == 4 and m["avoided_vs_spy"] > 0
    assert {r[0] for r in m["by_reason"]} == {"RISK_GATE", "FUNDING"}
    j = A.veto_metrics(vf, "5d", 0.0075, mean_interval, difference_interval, scope="juicio")["BUY"]
    assert j["blocked"] == 20                                   # los de "sin fondos" (mecánicos) quedan afuera


def test_report_runs_on_retro_prospective_and_veto():
    retro = _events(15, 2, -0.02).assign(decided_at=lambda f: f["decided_at"] - pd.Timedelta(days=60),
                                         date=lambda f: (pd.to_datetime(f["date"]) - pd.Timedelta(days=60)).dt.strftime("%Y-%m-%d"))
    pros = _events(30, 3, -0.04)
    ev = pd.concat([retro, pros], ignore_index=True)
    ev["decided_at"] = pd.to_datetime(ev["decided_at"]).dt.tz_localize("UTC")
    ev["has_holdings"], ev["decision_type"] = True, "SELL_FULL"
    vf = pd.DataFrame([{"date": "2026-06-01", "side": "BUY", "blocked": b, "block_reason": "score guard",
                        "block_category": "SCORE_GUARD" if b else None, "r_x_5d": r, "r_spy_5d": 0.0,
                        "r_x_20d": r, "r_spy_20d": 0.0} for b, r in [(False, 0.01), (True, -0.02)] * 10])
    ld = A.Loaded(sells=ev, plans=vf, holdings=pd.DataFrame(), canonical={"n": 50, "excess": 0.028,
                                                                       "interval": {"lower": 0.003, "upper": 0.045}},
                  freeze_ok=True)
    lines, dump = A.report(ld, ev, vf, mean_interval, difference_interval)
    text = "\n".join(lines)
    assert "+2.80%" in text and "APRUEBA" in text and "EXPLORATORIO" in text
    assert dump["prospective_progress"]["reached"] and dump["veto"]["juicio"]["5d"]["BUY"]["blocked"] == 10
    assert "con placebo válido" in text
    ld_empty = A.Loaded(sells=ev.iloc[:0], plans=vf.iloc[:0], holdings=pd.DataFrame(), freeze_ok=None)
    lines2, _ = A.report(ld_empty, ev.iloc[:0], vf.iloc[:0], mean_interval, difference_interval)
    assert any("no evaluable" in x for x in lines2)


def test_load_plumbing_with_fake_db(monkeypatch):
    """La carga usa el cargador canónico y lee block_reason y la cartera; acá con una DB falsa (sin SQL real)."""
    import types

    fake_asyncpg = types.SimpleNamespace(connect=None)
    monkeypatch.setitem(sys.modules, "asyncpg", sys.modules.get("asyncpg", fake_asyncpg))
    import src.analysis.rules_freeze as rf
    import src.analysis.viability_audit as va

    days = pd.date_range("2026-10-01 15:00", periods=30, freq="B", tz="UTC")
    raw = pd.DataFrame({
        "id": range(1, 31), "decided_at": days, "ticker": ["AAA", "BBB", "CCC"] * 10,
        "decision": ["SELL", "BUY", "BUY"] * 10, "final_score": 0.1,
        "source": ["execution_plan"] * 30, "status": ["EXECUTED", "BLOCKED", "APPROVED"] * 10,
        "decision_type": ["SELL_FULL", "BUY", "BUY"] * 10, "metric_scope": "", "outcome_basis": "canonical_cocos",
        "outcome_5d": 0.01, "outcome_20d": 0.02})

    async def fake_log(cfg):
        return raw.copy()

    async def fake_candles(cfg):
        return [(d.date(), 100.0 + i) for i, d in enumerate(pd.date_range("2026-09-20", periods=80))]

    class Conn:
        async def fetch(self, q, *params):
            if "information_schema" in q and "'decision_log'" in q:
                return [{"column_name": c} for c in ("block_reason", "decision_type")]
            if "information_schema" in q:
                return [{"column_name": "owner_chat_id"}]
            if "ANY(" in q:
                return [{"id": i, "block_reason": "riesgo" if i % 3 == 2 else None, "dt": None} for i in params[0]]
            if "FROM positions" in q:
                return [{"scraped_at": d, "ticker": t, "asset_type": "CEDEAR"} for d in days for t in ("AAA", "DDD")]
            raise AssertionError(q)

        async def close(self):
            return None

    async def connect(dsn):
        return Conn()

    monkeypatch.setattr(va, "load_viability_decision_log", fake_log)
    monkeypatch.setattr(va, "load_benchmark_candles", fake_candles)
    monkeypatch.setattr(rf, "load_manifest", lambda: None)
    monkeypatch.setitem(sys.modules, "asyncpg", types.SimpleNamespace(connect=connect))   # load() importa asyncpg adentro
    import asyncio

    ld = asyncio.run(A.load("postgresql://x@localhost/db", 180, 123))
    assert len(ld.sells) == 10 and set(ld.sells["decision"]) == {"SELL"}
    assert set(ld.plans["status"].str.upper()) == {"EXECUTED", "BLOCKED", "APPROVED"}
    assert (ld.plans.loc[ld.plans["status"].str.upper() == "BLOCKED", "block_reason"] == "riesgo").all()
    assert len(ld.holdings) == 60 and "n" in ld.canonical



def test_verdict_guards_freeze_maturity_and_placebo():
    sample, _ = A.contract_sample(_events(30, 3, -0.04))
    assert A.contract_verdict(sample, mean_interval, freeze_ok=None)["verdict"] == "SIN_VEREDICTO_FREEZE"
    assert A.contract_verdict(sample, mean_interval, freeze_ok=False)["verdict"] == "SIN_VEREDICTO_FREEZE"
    young = sample.copy()
    young.loc[young.index[-5:], "r_x_20d"] = None
    assert A.contract_verdict(young, mean_interval)["verdict"] == "ESPERANDO_20D"
    thin = sample.copy()
    thin.loc[thin.index[: len(thin) // 2], "r_others_5d"] = None
    v = A.contract_verdict(thin, mean_interval)
    assert not v["placebo_ok"] and v["verdict"] != "APRUEBA"


def test_split_intentions_dedupes_allowed_together_and_drops_ambiguous():
    from src.analysis.unified_audit import dedupe_intentions

    t = pd.Timestamp("2026-06-01T15:00Z")
    rows = pd.DataFrame({
        "id": [1, 2, 3, 4], "ticker": ["AAA", "AAA", "BBB", "BBB"], "decision": ["BUY"] * 4,
        "status": ["APPROVED", "EXECUTED", "APPROVED", "BLOCKED"],
        "decided_at": [t, t + pd.Timedelta(hours=1), t, t + pd.Timedelta(hours=2)], "date": ["2026-06-01"] * 4})
    out = A.split_intentions(rows, dedupe_intentions)
    assert list(out["id"]) == [2]                    # AAA una sola vez; BBB ambiguo (permitido y bloqueado)
    assert out.attrs["ambiguous"] == 1
