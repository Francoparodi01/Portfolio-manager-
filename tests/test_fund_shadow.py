"""Tests del Fondo Sombra USD (cartera ficticia). Sin red: proveedor estático."""
from __future__ import annotations

import sqlite3
from datetime import date, datetime, timedelta
from decimal import Decimal

import pytest

from src.fund_shadow.config import FundConfig
from src.fund_shadow.cronista import account_metrics, weekly_report, xirr
from src.fund_shadow.engine import FundEngine
from src.fund_shadow.models import NY, AssetInfo, Bar, CorporateAction, D
from src.fund_shadow.prices import StaticPriceProvider
from src.fund_shadow.store import Store
from src.fund_shadow.vigia import watch

MON = date(2026, 11, 30)


# ---------------------------------------------------------------- helpers
class Clock:
    def __init__(self, dt: datetime):
        self.now = dt

    def __call__(self):
        return self.now

    def at(self, d: date, hh: int = 18, mm: int = 0):
        self.now = datetime(d.year, d.month, d.day, hh, mm, tzinfo=NY)
        return self.now


def sessions(start: date, n: int) -> list[date]:
    out, d = [], start
    while len(out) < n:
        if d.weekday() < 5:
            out.append(d)
        d += timedelta(days=1)
    return out


def S(i: int) -> date:
    return sessions(MON, i + 1)[i]


def mk_bars(symbol: str, rows: list) -> list[Bar]:
    """rows: precio (flat) o tupla (open, high, low, close) por rueda desde MON."""
    out = []
    for d, r in zip(sessions(MON - timedelta(days=14), len(rows) + 10)[10:], rows, strict=True):
        o, h, lo, c = (r, r, r, r) if not isinstance(r, tuple) else r
        out.append(Bar(symbol, d, D(o), D(h), D(lo), D(c)))
    return out


def history(symbol: str, price=100) -> list[Bar]:
    """10 ruedas previas a MON a precio fijo, para precio de referencia."""
    return [Bar(symbol, d, D(price), D(price), D(price), D(price)) for d in sessions(MON - timedelta(days=14), 10)]


INFO = {
    "SPY": AssetInfo("SPY", "ETF", "SPDR S&P 500 ETF Trust"),
    "NVDA": AssetInfo("NVDA", "EQUITY", "NVIDIA Corporation"),
    "AMD": AssetInfo("AMD", "EQUITY", "Advanced Micro Devices"),
    "TQQQ": AssetInfo("TQQQ", "ETF", "ProShares UltraPro QQQ"),
    "XLEV": AssetInfo("XLEV", "ETF", "Direxion Daily Energy Bull 3X Shares"),
    "BTC-USD": AssetInfo("BTC-USD", "CRYPTOCURRENCY", "Bitcoin USD"),
}


def build(tmp_path, bars: dict, actions: dict | None = None, slippage="0", **over):
    cfg = FundConfig.model_validate({
        "db_path": str(tmp_path / "output" / "fs.sqlite3"),
        "start_date": MON.isoformat(),
        "slippage_pct": slippage,
        "accounts": [
            {"account_id": "BENCH_SPY", "core_pct": "100"},
            {"account_id": "CORE_SAT", "core_pct": "70"},
            {"account_id": "AGENTS_100", "core_pct": "0"},
        ],
        **over,
    })
    full = {s: history(s, b[0].open) + b for s, b in bars.items()}
    prov = StaticPriceProvider(full, actions or {}, dict(INFO))
    clock = Clock(datetime(2026, 11, 30, 7, 0, tzinfo=NY))
    eng = FundEngine(cfg, Store(cfg.db_path), prov, clock)
    eng.init_accounts()
    return eng, clock, prov


def plan(pid: str, created: datetime, actions: list, account="AGENTS_100", watchlist=None) -> dict:
    return {"schema_version": "fund-shadow-plan-v1", "plan_id": pid, "account_id": account,
            "created_at": created.isoformat(), "source_agent": "pm_stub", "actions": actions,
            "watchlist": watchlist or []}


def buy(symbol="NVDA", stop=90, amount=None, **kw):
    a = {"type": "BUY", "symbol": symbol, "stop_price": stop, "reason": "test buy", **kw}
    if amount is not None:
        a["amount_usd"] = amount
    return a


def fills(eng, acc="AGENTS_100"):
    return eng.store.q("SELECT * FROM fills WHERE account_id=? ORDER BY id", (acc,))


# ---------------------------------------------------------------- depósitos y núcleo
def test_deposits_core_split_and_benchmark(tmp_path):
    eng, clock, _ = build(tmp_path, {"SPY": mk_bars("SPY", [100] * 10)})
    clock.at(S(9))
    eng.run()
    st = eng.store
    assert st.total_deposits("BENCH_SPY") == Decimal("200")  # 2 semanas
    # 30% de cada aporte es del satélite; como está ocioso, queda estacionado en SPY (precio plano, sin slippage)
    assert eng.sat_spendable("CORE_SAT", clock.now) == Decimal("60")
    assert eng.sat_spendable("AGENTS_100", clock.now) == Decimal("200")
    assert eng.parking("AGENTS_100") is not None
    spy = [f for f in fills(eng, "BENCH_SPY") if f["side"] == "BUY"]
    assert [f["session_date"] for f in spy] == [S(0).isoformat(), S(5).isoformat()]
    assert st.sleeve_cash("BENCH_SPY", "CORE") == Decimal("0")


def test_twr_ignores_deposits_and_mwr_differs(tmp_path):
    # sube a 200 el viernes; el 2º aporte entra a 200: TWR = +100% exacto, resultado en USD = +100
    eng, clock, _ = build(tmp_path, {"SPY": mk_bars("SPY", [100] * 4 + [200] * 6)})
    clock.at(S(9))
    eng.run()
    m = account_metrics(eng.store, "BENCH_SPY")
    assert m["twr"] == pytest.approx(Decimal("1.0"), abs=Decimal("1e-9"))
    assert m["nav"] == Decimal("300")  # 1 acción a 200 + 0,5 acción a 200
    assert m["pnl"] == Decimal("100")


def test_run_is_idempotent(tmp_path):
    eng, clock, _ = build(tmp_path, {"SPY": mk_bars("SPY", [100] * 6)})
    clock.at(S(5))
    eng.run()
    n1 = eng.store.q("SELECT COUNT(*) FROM nav_daily")[0][0]
    eng.run()
    assert eng.store.q("SELECT COUNT(*) FROM nav_daily")[0][0] == n1 == 18
    assert eng.store.total_deposits("BENCH_SPY") == Decimal("200")


# ---------------------------------------------------------------- PIT y fills
def test_plan_fills_next_open_not_same_day(tmp_path):
    nvda = mk_bars("NVDA", [(100, 101, 99, 100), (105, 106, 104, 105), 105, 105])
    eng, clock, _ = build(tmp_path, {"SPY": mk_bars("SPY", [100] * 4), "NVDA": nvda})
    clock.at(S(0), 18, 0)
    eng.run()
    clock.at(S(0), 18, 5)
    res = eng.apply_plan(plan("p1", clock.now, [buy(amount=10, stop=90)]))
    assert res["status"] == "APPLIED" and res["actions"][0]["status"] == "ACCEPTED"
    o = eng.store.q("SELECT * FROM orders WHERE order_id='p1:0'")[0]
    assert D(o["ref_price"]) == Decimal("100")  # cierre del lunes
    clock.at(S(1))
    eng.run()
    f = [x for x in fills(eng) if x["symbol"] == "NVDA"][0]
    assert f["session_date"] == S(1).isoformat() and D(f["price"]) == Decimal("105")


def test_ref_price_excludes_unfinished_bar(tmp_path):
    nvda = mk_bars("NVDA", [100, 130, 130])
    eng, clock, _ = build(tmp_path, {"SPY": mk_bars("SPY", [100] * 3), "NVDA": nvda})
    clock.at(S(0))
    eng.run()
    clock.at(S(1), 15, 0)  # martes en rueda: la vela del martes no es final
    eng.apply_plan(plan("p1", clock.now, [buy(amount=10, stop=90)]))
    o = eng.store.q("SELECT ref_price FROM orders WHERE order_id='p1:0'")[0]
    assert D(o[0]) == Decimal("100")
    assert eng.store.bar("NVDA", S(1)) is None


def test_slippage_applied_to_market_fill(tmp_path):
    eng, clock, _ = build(tmp_path, {"SPY": mk_bars("SPY", [100] * 2)}, slippage="0.15")
    clock.at(S(0))
    eng.run()
    f = fills(eng, "BENCH_SPY")[0]
    assert D(f["price"]) == Decimal("100.15") and D(f["raw_price"]) == Decimal("100")


def test_limit_order_not_touched_expires_day(tmp_path):
    nvda = mk_bars("NVDA", [100, (100, 101, 98, 99), 99])
    eng, clock, _ = build(tmp_path, {"SPY": mk_bars("SPY", [100] * 3), "NVDA": nvda})
    clock.at(S(0))
    eng.run()
    eng.apply_plan(plan("p1", clock.now, [buy(amount=10, stop=90, order_type="LIMIT", limit_price=95)]))
    clock.at(S(1))
    eng.run()
    assert eng.store.order_status("p1:0") == "EXPIRED"
    assert not [f for f in fills(eng) if f["symbol"] == "NVDA"]


def test_limit_order_fills_at_limit_intraday(tmp_path):
    nvda = mk_bars("NVDA", [100, (100, 101, 94, 99), 99])
    eng, clock, _ = build(tmp_path, {"SPY": mk_bars("SPY", [100] * 3), "NVDA": nvda})
    clock.at(S(0))
    eng.run()
    eng.apply_plan(plan("p1", clock.now, [buy(amount=10, stop=90, order_type="LIMIT", limit_price=95)]))
    clock.at(S(1))
    eng.run()
    f = [x for x in fills(eng) if x["symbol"] == "NVDA"][0]
    assert D(f["price"]) == Decimal("95") and f["fill_rule"] == "LIMIT"


def test_buy_cancelled_when_open_gaps_below_stop(tmp_path):
    nvda = mk_bars("NVDA", [100, (89, 92, 88, 90), 90])
    eng, clock, _ = build(tmp_path, {"SPY": mk_bars("SPY", [100] * 3), "NVDA": nvda})
    clock.at(S(0))
    eng.run()
    eng.apply_plan(plan("p1", clock.now, [buy(amount=10, stop=90)]))
    clock.at(S(1))
    eng.run()
    assert eng.store.order_status("p1:0") == "CANCELLED"
    ev = eng.store.q("SELECT detail FROM order_events WHERE order_id='p1:0' AND status='CANCELLED'")[0][0]
    assert "GAP_DEBAJO_DEL_STOP" in ev


# ---------------------------------------------------------------- stops y objetivos
def _open_position(tmp_path, nvda_rows, targets=None, stop=90, slippage="0"):
    nvda = mk_bars("NVDA", nvda_rows)
    eng, clock, prov = build(tmp_path, {"SPY": mk_bars("SPY", [100] * len(nvda_rows)), "NVDA": nvda},
                             slippage=slippage)
    clock.at(S(0))
    eng.run()
    eng.apply_plan(plan("p1", clock.now, [buy(amount=10, stop=stop, targets=targets or [])]))
    return eng, clock, prov


def test_gap_through_stop_fills_at_open(tmp_path):
    eng, clock, _ = _open_position(tmp_path, [100, 100, (85, 86, 84, 85)])
    clock.at(S(2))
    eng.run()
    sell = [f for f in fills(eng) if f["side"] == "SELL"][0]
    assert sell["fill_rule"] == "STOP_GAP" and D(sell["price"]) == Decimal("85")


def test_intraday_stop_fills_at_stop(tmp_path):
    eng, clock, _ = _open_position(tmp_path, [100, 100, (95, 96, 88, 92)])
    clock.at(S(2))
    eng.run()
    sell = [f for f in fills(eng) if f["side"] == "SELL"][0]
    assert sell["fill_rule"] == "STOP" and D(sell["price"]) == Decimal("90")


def test_stop_wins_when_stop_and_target_same_day(tmp_path):
    eng, clock, _ = _open_position(tmp_path, [100, 100, (100, 125, 85, 100)],
                                   targets=[{"price": 120, "sell_pct": 50}])
    clock.at(S(2))
    eng.run()
    sells = [f for f in fills(eng) if f["side"] == "SELL"]
    assert [s["fill_rule"] for s in sells if s["symbol"] == "NVDA"] == ["STOP"]
    assert not [p for p in eng.store.open_positions("AGENTS_100") if p.symbol == "NVDA"]


def test_partial_target_then_rest_kept(tmp_path):
    eng, clock, _ = _open_position(tmp_path, [100, 100, (110, 125, 108, 121), 121],
                                   targets=[{"price": 120, "sell_pct": 50}, {"price": 150, "sell_pct": 100}])
    clock.at(S(3))
    eng.run()
    sells = [f for f in fills(eng) if f["side"] == "SELL"]
    assert len(sells) == 1 and sells[0]["fill_rule"] == "TARGET@120" and D(sells[0]["price"]) == Decimal("120")
    pos = eng.store.open_positions("AGENTS_100")
    nv = [p for p in pos if p.symbol == "NVDA"][0]
    assert nv.shares == pytest.approx(D(sells[0]["shares"]), abs=Decimal("1e-8"))


def test_gap_up_through_target_fills_at_open(tmp_path):
    eng, clock, _ = _open_position(tmp_path, [100, 100, (130, 131, 128, 130)],
                                   targets=[{"price": 120, "sell_pct": 100}])
    clock.at(S(2))
    eng.run()
    sell = [f for f in fills(eng) if f["side"] == "SELL"][0]
    assert sell["fill_rule"] == "TARGET_GAP@120" and D(sell["price"]) == Decimal("130")


# ---------------------------------------------------------------- reglas
def test_stop_never_lowered_app_and_db(tmp_path):
    eng, clock, _ = _open_position(tmp_path, [100, 100, 100, 100])
    clock.at(S(1))
    eng.run()
    clock.at(S(1), 18, 10)
    r = eng.apply_plan(plan("p2", clock.now, [{"type": "RAISE_STOP", "symbol": "NVDA", "stop_price": 80,
                                                "reason": "bajarlo"}]))
    assert r["actions"][0]["reasons"] == ["STOP_NUNCA_SE_BAJA"]
    r = eng.apply_plan(plan("p3", clock.now, [{"type": "RAISE_STOP", "symbol": "NVDA", "stop_price": 95,
                                                "reason": "subirlo"}]))
    assert r["actions"][0]["status"] == "ACCEPTED"
    pid = eng.store.open_positions("AGENTS_100")[0].position_id
    assert eng.store.current_stop(pid) == Decimal("95")
    with pytest.raises(sqlite3.IntegrityError, match="nunca se baja"):
        eng.store.x("INSERT INTO stops (position_id, account_id, symbol, ts, kind, stop_price, reason) "
                    "VALUES (?,?,?,?,?,?,?)", (pid, "AGENTS_100", "NVDA", "x", "RAISE", "50", "trampa"))


def test_add_to_position_cannot_lower_stop(tmp_path):
    eng, clock, _ = _open_position(tmp_path, [100, 100, 100])
    clock.at(S(1))
    eng.run()
    clock.at(S(1), 18, 10)
    r = eng.apply_plan(plan("p2", clock.now, [buy(amount=2, stop=80)]))
    assert "STOP_MENOR_AL_VIGENTE" in r["actions"][0]["reasons"]


@pytest.mark.parametrize("action,reason", [
    (buy(stop=None, amount=10), "STOP_OBLIGATORIO"),
    (buy(symbol="TQQQ", amount=10), "APALANCADO_O_INVERSO"),
    (buy(symbol="XLEV", amount=10), "APALANCADO_O_INVERSO_POR_NOMBRE"),
    (buy(symbol="BTC-USD", amount=10), "TIPO_NO_PERMITIDO:CRYPTOCURRENCY"),
    (buy(symbol="AMD", amount=10), "SIN_INFO_DEL_ACTIVO"),
    (buy(amount=500), "EFECTIVO_INSUFICIENTE"),
    (buy(amount=50), "RIESGO_EXCEDIDO"),
    (buy(stop=101, amount=5), "STOP_ENCIMA_DE_LA_ENTRADA"),
    (buy(amount=5, targets=[{"price": 99, "sell_pct": 100}]), "OBJETIVO_DEBAJO_DE_LA_ENTRADA"),
    ({"type": "SELL", "symbol": "NVDA", "sell_all": True, "reason": "vender"}, "SIN_POSICION"),
])
def test_gate_rejections(tmp_path, action, reason):
    bars = {"SPY": mk_bars("SPY", [100] * 2), "NVDA": mk_bars("NVDA", [100] * 2),
            "TQQQ": mk_bars("TQQQ", [100] * 2), "XLEV": mk_bars("XLEV", [100] * 2),
            "BTC-USD": mk_bars("BTC-USD", [100] * 2), "AMD": mk_bars("AMD", [100] * 2)}
    eng, clock, prov = build(tmp_path, bars)
    prov._info.pop("AMD")
    clock.at(S(0))
    eng.run()
    r = eng.apply_plan(plan("p1", clock.now, [action]))
    assert r["actions"][0]["status"] == "REJECTED"
    assert reason in r["actions"][0]["reasons"]


def test_allowed_exception_unblocks_inverse(tmp_path):
    bars = {"SPY": mk_bars("SPY", [100] * 2), "TQQQ": mk_bars("TQQQ", [100] * 2)}
    eng, clock, _ = build(tmp_path, bars, allowed_exceptions=["TQQQ"])
    clock.at(S(0))
    eng.run()
    r = eng.apply_plan(plan("p1", clock.now, [buy(symbol="TQQQ", amount=5)]))
    assert r["actions"][0]["status"] == "ACCEPTED"


def test_risk_sizing_when_amount_omitted(tmp_path):
    eng, clock, _ = build(tmp_path, {"SPY": mk_bars("SPY", [100] * 2), "NVDA": mk_bars("NVDA", [100] * 2)})
    clock.at(S(0))
    eng.run()
    r = eng.apply_plan(plan("p1", clock.now, [buy(stop=90)]))
    a = r["actions"][0]
    # NAV 100, riesgo 1% = 1 USD; 10 USD de riesgo por acción -> 0,1 acción -> 10 USD
    assert a["sizing"] == "RISK" and a["amount_usd"] == pytest.approx(Decimal("10"), abs=Decimal("0.001"))


def test_benchmark_account_rejects_plans(tmp_path):
    eng, clock, _ = build(tmp_path, {"SPY": mk_bars("SPY", [100] * 2), "NVDA": mk_bars("NVDA", [100] * 2)})
    clock.at(S(0))
    eng.run()
    r = eng.apply_plan(plan("p1", clock.now, [buy(amount=5)], account="BENCH_SPY"))
    assert r["status"] == "REJECTED" and "CUENTA_NO_DISCRECIONAL" in r["reasons"]


def test_no_withdrawals_in_schema(tmp_path):
    eng, _, _ = build(tmp_path, {"SPY": mk_bars("SPY", [100])})
    sql = ("INSERT INTO cash_flows (account_id, ts, session_date, week_key, kind, sleeve, amount) "
           "VALUES ('AGENTS_100','x','2026-12-01','W',?, 'SAT', ?)")
    with pytest.raises(sqlite3.IntegrityError):
        eng.store.x(sql, ("DEPOSIT", "-50"))
    with pytest.raises(sqlite3.IntegrityError):
        eng.store.x(sql, ("WITHDRAWAL", "50"))


def test_ledger_is_append_only(tmp_path):
    eng, clock, _ = build(tmp_path, {"SPY": mk_bars("SPY", [100] * 2)})
    clock.at(S(0))
    eng.run()
    with pytest.raises(sqlite3.IntegrityError, match="append-only"):
        eng.store.x("UPDATE fills SET price='1'")
    with pytest.raises(sqlite3.IntegrityError, match="append-only"):
        eng.store.x("DELETE FROM nav_daily")


# ---------------------------------------------------------------- planes
def test_plan_idempotency_and_conflict(tmp_path):
    eng, clock, _ = build(tmp_path, {"SPY": mk_bars("SPY", [100] * 2), "NVDA": mk_bars("NVDA", [100] * 2)})
    clock.at(S(0))
    eng.run()
    p = plan("p1", clock.now, [buy(amount=5)])
    assert eng.apply_plan(p)["status"] == "APPLIED"
    assert eng.apply_plan(p)["status"] == "ALREADY_APPLIED"
    p2 = plan("p1", clock.now, [buy(amount=6)])
    assert eng.apply_plan(p2)["status"] == "CONFLICT"
    assert eng.store.q("SELECT COUNT(*) FROM orders WHERE plan_id='p1'")[0][0] == 1


def test_backdated_and_future_plans_rejected(tmp_path):
    eng, clock, _ = build(tmp_path, {"SPY": mk_bars("SPY", [100] * 3), "NVDA": mk_bars("NVDA", [100] * 3)})
    clock.at(S(2))
    eng.run()
    r = eng.apply_plan(plan("old", clock.now - timedelta(days=2), [buy(amount=5)]))
    assert r["status"] == "REJECTED" and "PLAN_RETROFECHADO" in r["reasons"]
    r = eng.apply_plan(plan("fut", clock.now + timedelta(hours=3), [buy(amount=5)]))
    assert "PLAN_EN_EL_FUTURO" in r["reasons"]


def test_cancel_pending_order(tmp_path):
    eng, clock, _ = build(tmp_path, {"SPY": mk_bars("SPY", [100] * 3), "NVDA": mk_bars("NVDA", [100] * 3)})
    clock.at(S(0))
    eng.run()
    eng.apply_plan(plan("p1", clock.now, [buy(amount=5, order_type="LIMIT", limit_price=95, time_in_force="GTC")]))
    clock.at(S(0), 18, 20)
    r = eng.apply_plan(plan("p2", clock.now, [{"type": "CANCEL", "order_id": "p1:0", "reason": "ya no"}]))
    assert r["actions"][0]["status"] == "ACCEPTED"
    assert eng.store.order_status("p1:0") == "CANCELLED"


def test_gtc_expires_after_max_sessions(tmp_path):
    eng, clock, _ = build(tmp_path, {"SPY": mk_bars("SPY", [100] * 6), "NVDA": mk_bars("NVDA", [100] * 6)},
                          gtc_max_sessions=3)
    clock.at(S(0))
    eng.run()
    eng.apply_plan(plan("p1", clock.now, [buy(amount=5, order_type="LIMIT", limit_price=95, time_in_force="GTC")]))
    clock.at(S(2))
    eng.run()
    assert eng.store.order_status("p1:0") == "PENDING"
    clock.at(S(3))
    eng.run()
    assert eng.store.order_status("p1:0") == "EXPIRED"


# ---------------------------------------------------------------- eventos corporativos
def test_split_adjusts_shares_stop_and_targets(tmp_path):
    nvda = mk_bars("NVDA", [100, 100, 50, 50])
    acts = {"NVDA": [CorporateAction("NVDA", S(2), "SPLIT", D(2))]}
    eng, clock, prov = build(tmp_path, {"SPY": mk_bars("SPY", [100] * 4), "NVDA": nvda}, actions=acts)
    clock.at(S(0))
    eng.run()
    eng.apply_plan(plan("p1", clock.now, [buy(amount=10, stop=90, targets=[{"price": 150, "sell_pct": 100}])]))
    clock.at(S(3))
    eng.run()
    p = eng.store.open_positions("AGENTS_100")[0]
    assert p.shares == pytest.approx(Decimal("0.2"), abs=Decimal("1e-8"))
    assert eng.store.current_stop(p.position_id) == Decimal("45")
    assert D(eng.store.current_targets(p.position_id)[0]["price"]) == Decimal("75")
    navs = [D(r["sat_value"]) for r in eng.store.nav_series("AGENTS_100")]
    assert navs[1] == navs[2] == navs[3]  # el split no mueve el NAV
    assert not [f for f in fills(eng) if f["side"] == "SELL"]  # 50 no es stop (45)


def test_dividend_with_withholding(tmp_path):
    acts = {"SPY": [CorporateAction("SPY", S(2), "DIVIDEND", D("1"))]}
    eng, clock, _ = build(tmp_path, {"SPY": mk_bars("SPY", [100] * 3)}, actions=acts)
    clock.at(S(2))
    eng.run()
    inc = eng.store.q("SELECT * FROM income WHERE account_id='BENCH_SPY'")[0]
    assert D(inc["gross"]) == Decimal("1") and D(inc["net"]) == Decimal("0.7")
    assert eng.store.sleeve_cash("BENCH_SPY", "CORE") == Decimal("0.7")


def test_missing_bar_blocks_run(tmp_path):
    nvda = mk_bars("NVDA", [100, 100])  # falta la 3ª rueda
    eng, clock, _ = build(tmp_path, {"SPY": mk_bars("SPY", [100] * 3), "NVDA": nvda})
    clock.at(S(0))
    eng.run()
    eng.apply_plan(plan("p1", clock.now, [buy(amount=10)]))
    clock.at(S(2))
    out = eng.run()
    assert out["blocked"] == {"session": S(2).isoformat(), "missing": ["NVDA"]}
    assert eng.store.nav_row("AGENTS_100", S(2)) is None


# ---------------------------------------------------------------- vigía y cronista
def test_vigia_alerts_and_dedupe(tmp_path):
    eng, clock, prov = _open_position(tmp_path, [100, 100, 100], targets=[{"price": 120, "sell_pct": 100}])
    clock.at(S(1))
    eng.run()
    clock.at(S(2), 12, 0)
    prov.set_last("NVDA", "91.5", clock.now)
    new = watch(eng)
    assert [a["kind"] for a in new] == ["STOP_CERCA"]
    assert watch(eng) == []  # misma alerta, mismo día: no se repite
    prov.set_last("NVDA", "89", clock.now)
    assert [a["kind"] for a in watch(eng)] == ["STOP_CRUZADO"]


def test_vigia_buy_zone_from_watchlist(tmp_path):
    eng, clock, prov = build(tmp_path, {"SPY": mk_bars("SPY", [100] * 2), "AMD": mk_bars("AMD", [100] * 2)})
    clock.at(S(0))
    eng.run()
    eng.apply_plan(plan("p1", clock.now, [], watchlist=[{"symbol": "AMD", "zone_low": 90, "zone_high": 95,
                                                           "reason": "soporte"}]))
    clock.at(S(1), 12, 0)
    prov.set_last("AMD", "93", clock.now)
    assert [a["kind"] for a in watch(eng)] == ["ZONA_DE_COMPRA"]


def test_weekly_report(tmp_path):
    eng, clock, _ = _open_position(tmp_path, [100, 100, (95, 96, 88, 92), 92, 92])
    clock.at(S(4))
    eng.run()
    md = weekly_report(eng.store, eng.cfg)
    assert md.startswith("# CARTERA FICTICIA — SIMULACIÓN")
    for s in ("BENCH_SPY", "CORE_SAT", "AGENTS_100", "no son concluyentes", "STOP", "NVDA", "✘"):
        assert s in md


def test_xirr_known_value():
    r = xirr([(date(2025, 1, 1), -100.0), (date(2026, 1, 1), 110.0)])
    assert r == pytest.approx(0.10, abs=1e-6)
    assert xirr([(date(2025, 1, 1), -100.0)]) is None


def test_config_benchmark_must_be_full_core():
    with pytest.raises(ValueError):
        FundConfig.model_validate({"start_date": "2026-11-30", "benchmark_account": "AA",
                                   "accounts": [{"account_id": "AA", "core_pct": "50"}]})



# ---------------------------------------------------------------- estacionamiento del efectivo ocioso
def test_idle_cash_parked_and_released_for_pm_buy(tmp_path):
    nvda = mk_bars("NVDA", [100, 100, 100])
    eng, clock, _ = build(tmp_path, {"SPY": mk_bars("SPY", [100, 100, 100]), "NVDA": nvda,
                                     "AMD": mk_bars("AMD", [100, 100, 100])})
    clock.at(S(0))
    eng.run()  # lunes: depósito de 100 en el satélite, orden de estacionar para la apertura del martes
    assert eng.store.sleeve_cash("AGENTS_100", "SAT") == Decimal("100") and eng.parking("AGENTS_100") is None
    r = eng.apply_plan(plan("p1", clock.now, [buy(amount=10, stop=90)]))
    assert r["actions"][0]["status"] == "ACCEPTED"
    clock.at(S(1))
    eng.run()  # martes: la compra del PM sale primero; lo que sobra se estaciona
    rules = [(f["symbol"], f["fill_rule"]) for f in fills(eng)]
    assert ("NVDA", "MARKET_OPEN") in rules and ("SPY", "PARK_IN") in rules
    park = eng.parking("AGENTS_100")
    assert park.shares == Decimal("0.9") and eng.store.sleeve_cash("AGENTS_100", "SAT") == Decimal("0")
    clock.at(S(1), 18, 10)
    r = eng.apply_plan(plan("p2", clock.now, [buy(symbol="AMD", amount=5, stop=90)]))
    assert r["actions"][0]["status"] == "ACCEPTED"  # el gate cuenta lo estacionado como disponible
    clock.at(S(2))
    eng.run()
    out = [f for f in fills(eng) if f["fill_rule"] == "PARK_OUT"]
    assert out and D(out[0]["gross"]) >= Decimal("5")  # vendió lo estacionado necesario a la apertura


def test_core_symbol_reserved_in_satellite_when_parking(tmp_path):
    eng, clock, _ = build(tmp_path, {"SPY": mk_bars("SPY", [100] * 3)})
    clock.at(S(1))
    eng.run()
    r = eng.apply_plan(plan("p1", clock.now, [buy(symbol="SPY", amount=5, stop=90),
                                              {"type": "SELL", "symbol": "SPY", "sell_all": True, "reason": "vender"}]))
    assert all("SIMBOLO_RESERVADO_PARA_EL_ESTACIONAMIENTO" in a["reasons"] and a["status"] == "REJECTED"
               for a in r["actions"])


def test_parking_can_be_disabled(tmp_path):
    eng, clock, _ = build(tmp_path, {"SPY": mk_bars("SPY", [100] * 3)}, park_idle_cash=False)
    clock.at(S(2))
    eng.run()
    assert eng.parking("AGENTS_100") is None and eng.store.sleeve_cash("AGENTS_100", "SAT") == Decimal("100")


def test_invalid_bars_are_dropped_and_reported(tmp_path):
    from src.fund_shadow.prices import sync_prices
    bad = mk_bars("NVDA", [100, (0, 101, 99, 100), (100, 98, 99, 100)])
    eng, clock, prov = build(tmp_path, {"SPY": mk_bars("SPY", [100] * 3), "NVDA": bad})
    clock.at(S(2))
    rep = sync_prices(eng.store, prov, ["NVDA"], MON - timedelta(days=30), S(2), clock.now)
    assert set(x.split(":")[1] for x in rep["invalid_bars"]["NVDA"]) == {"PRECIO_NO_POSITIVO",
                                                                          "MAXIMO_MENOR_QUE_MINIMO"}
    assert eng.store.bar("NVDA", S(1)) is None and eng.store.bar("NVDA", S(0)) is not None
