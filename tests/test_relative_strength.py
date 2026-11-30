"""Tests deterministas (sin red ni DB) de /rs y del módulo de fuerza relativa."""
from __future__ import annotations

import asyncio
import re
from datetime import date, datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from src.analysis import relative_strength as rsmod
from src.analysis.relative_strength import (
    LAGGARD,
    LAGGARD_IMPROVING,
    LEADER_IMPROVING,
    LEADER_WEAKENING,
    REASON_NO_UNDERLYING_LOCAL,
    REASON_SHORT_HISTORY,
    REASON_SMALL_UNIVERSE,
    REASON_STALE,
    RelativeStrengthStore,
    TickerRS,
    compute_rs_panel,
    percentile_ranks,
    quadrant_for,
    render_rs_report,
    ticker_rows,
    usd_symbol_for,
    weakening_transitions,
)
from src.core.telegram_format import validate_telegram_html

ROOT = Path(__file__).resolve().parents[1]


def _closes(n_symbols: int = 30, sessions: int = 120, seed: int = 7) -> pd.DataFrame:
    rng = np.random.RandomState(seed)
    idx = pd.bdate_range("2026-05-01", periods=sessions)
    data = {"SPY": 500 * np.cumprod(1 + rng.normal(0.0004, 0.01, sessions))}
    for i in range(n_symbols):
        data[f"S{i:02d}"] = 100 * np.cumprod(1 + rng.normal(0.0005 * (i - n_symbols / 2) / 10, 0.02, sessions))
    return pd.DataFrame(data, index=idx)


def _expected_pct(closes: pd.DataFrame, end: int, lookback: int = 63) -> dict[str, float]:
    start = end - lookback
    spy = closes["SPY"].iloc[end] / closes["SPY"].iloc[start] - 1
    excess = {c: closes[c].iloc[end] / closes[c].iloc[start] - 1 - spy for c in closes.columns if c != "SPY"}
    ranks = pd.Series(excess).rank(method="average")
    return {k: (r - 1) / (len(ranks) - 1) * 100 for k, r in ranks.items()}


# ---------------------------------------------------------------- percentil y cálculo


def test_percentile_ranks_bounds_and_ties():
    pct = percentile_ranks({"A": 1.0, "B": 2.0, "C": 2.0, "D": 3.0})
    assert pct["A"] == 0.0 and pct["D"] == 100.0
    assert pct["B"] == pct["C"] == pytest.approx(50.0)
    assert percentile_ranks({}) == {}
    assert percentile_ranks({"X": 0.1}) == {"X": 50.0}


def test_rs_panel_matches_independent_formula_and_delta():
    closes = _closes()
    panel = compute_rs_panel(closes)
    last = len(closes) - 1
    now, prev = _expected_pct(closes, last), _expected_pct(closes, last - 5)
    assert panel.as_of == closes.index[-1].date()
    assert panel.prev_as_of == closes.index[-6].date()
    assert panel.universe_count == 30
    for sym, exp in now.items():
        item = panel.get(sym)
        assert item.rs == pytest.approx(exp)
        assert item.rs_delta_1w == pytest.approx(exp - prev[sym])
        assert item.quadrant == quadrant_for(item.rs, item.rs_delta_1w)
        assert item.null_reason is None


def test_rs_panel_flags_stale_and_short_history_without_inventing():
    closes = _closes()
    closes.loc[closes.index[-1], "S01"] = np.nan          # sin cierre en la última rueda de SPY
    closes.loc[: closes.index[-60], "S02"] = np.nan       # menos de 63 ruedas
    panel = compute_rs_panel(closes)
    assert panel.get("S01").rs is None and panel.get("S01").null_reason == REASON_STALE
    assert panel.get("S02").rs is None and panel.get("S02").null_reason == REASON_SHORT_HISTORY
    assert panel.universe_count == 28


def test_rs_panel_small_universe_returns_null_with_warning():
    panel = compute_rs_panel(_closes(n_symbols=5))
    assert panel.universe_count == 0
    assert all(item.rs is None and item.null_reason == REASON_SMALL_UNIVERSE for item in panel.by_symbol.values())
    assert any(REASON_SMALL_UNIVERSE in w for w in panel.warnings)


def test_rs_panel_without_benchmark():
    panel = compute_rs_panel(_closes().drop(columns=["SPY"]))
    assert panel.as_of is None and panel.universe_count == 0
    assert all(item.rs is None for item in panel.by_symbol.values())


def test_rs_panel_is_deterministic():
    a, b = compute_rs_panel(_closes()), compute_rs_panel(_closes())
    assert a == b


# ---------------------------------------------------------------- cuadrante y transición


@pytest.mark.parametrize(
    ("rs", "delta", "expected"),
    [
        (80, 5, LEADER_IMPROVING),
        (50, 0, LEADER_WEAKENING),     # bordes: RS ≥ 50 y delta ≤ 0
        (70, -3, LEADER_WEAKENING),
        (49.9, 0.1, LAGGARD_IMPROVING),
        (10, 0, LAGGARD),
        (None, 3, None),
        (60, None, None),
    ],
)
def test_quadrant_for(rs, delta, expected):
    assert quadrant_for(rs, delta) == expected


def test_quadrant_thresholds_are_named_constants():
    assert rsmod.RS_LEADER_THRESHOLD == 50.0
    assert rsmod.RS_DELTA_IMPROVING_THRESHOLD == 0.0
    assert rsmod.RS_LOOKBACK_SESSIONS == 63 and rsmod.RS_DELTA_SESSIONS == 5


def test_weakening_transitions_only_on_change_against_saved_run():
    current = {"NVDA": LEADER_WEAKENING, "AAPL": LEADER_WEAKENING, "MSFT": LEADER_WEAKENING, "KO": LAGGARD}
    previous = {"NVDA": LEADER_IMPROVING, "AAPL": LEADER_WEAKENING, "KO": LEADER_IMPROVING}
    assert weakening_transitions(current, previous) == [("NVDA", LEADER_IMPROVING)]
    assert weakening_transitions(current, {}) == []
    assert weakening_transitions({"X": LEADER_WEAKENING}, {"X": None}) == [("X", None)]


# ---------------------------------------------------------------- símbolos USD


def test_usd_symbol_mapping():
    assert usd_symbol_for("NVDA", "CEDEARS") == ("NVDA", None)
    assert usd_symbol_for("BRKB", "CEDEAR") == ("BRK-B", None)
    assert usd_symbol_for("YPFD", "ACCIONES") == ("YPF", None)
    assert usd_symbol_for("GGAL", "ACCION") == ("GGAL", None)
    assert usd_symbol_for("ALUA", "ACCIONES") == (None, REASON_NO_UNDERLYING_LOCAL)
    sym, reason = usd_symbol_for("AL30", "BONO")
    assert sym is None and "BONO" in reason


def test_ticker_rows_maps_local_tickers_and_marks_portfolio():
    closes = _closes().rename(columns={"S00": "YPF", "S01": "BRK-B"})
    panel = compute_rs_panel(closes)
    assets = [
        {"ticker": "YPFD", "asset_type": "ACCIONES"},
        {"ticker": "BRKB", "asset_type": "CEDEARS"},
        {"ticker": "ALUA", "asset_type": "ACCIONES"},
        {"ticker": "ZZZZ", "asset_type": "CEDEARS"},
        {"ticker": "YPFD", "asset_type": "ACCIONES"},
    ]
    rows = {r.ticker: r for r in ticker_rows(panel, assets, portfolio=["YPFD", "ALUA"])}
    assert set(rows) == {"YPFD", "BRKB", "ALUA", "ZZZZ"}
    assert rows["YPFD"].usd_symbol == "YPF" and rows["YPFD"].rs == panel.get("YPF").rs
    assert rows["YPFD"].in_portfolio and not rows["BRKB"].in_portfolio
    assert rows["ALUA"].rs is None and rows["ALUA"].null_reason == REASON_NO_UNDERLYING_LOCAL
    assert rows["ZZZZ"].rs is None and rows["ZZZZ"].null_reason == rsmod.REASON_NO_USD_DATA


# ---------------------------------------------------------------- Telegram


def _row(ticker, rs=None, delta=None, quad=None, reason=None, held=True, sym=None):
    return TickerRS(ticker, "CEDEARS", sym or ticker, held, rs, delta, None, quad, reason)


def test_render_groups_quadrants_alerts_and_disclaimer():
    rows = [
        _row("NVDA", 82, 4, LEADER_IMPROVING),
        _row("AAPL", 66, -8, LEADER_WEAKENING),
        _row("KO", 20, -1, LAGGARD),
        _row("ALUA", reason=REASON_NO_UNDERLYING_LOCAL),
        _row("MSFT", 99, 1, LEADER_IMPROVING, held=False),
    ]
    text = render_rs_report(
        rows, as_of=date(2026, 11, 27), prev_as_of=date(2026, 11, 20), universe_count=300,
        transitions=[("AAPL", LEADER_IMPROVING)], saved=5,
    )
    assert "Pasaron a líder debilitándose" in text and "<b>AAPL</b> (antes: líder mejorando)" in text
    assert text.index("Líder mejorando") < text.index("Líder debilitándose") < text.index("Rezagada")
    assert "RS 82 (+4)" in text and "acción local sin ADR mapeado" in text
    assert "MSFT" not in text  # fuera de la cartera
    assert "Lectura, no recomendación; no cambia planes." in text
    ok, errors = validate_telegram_html(text)
    assert ok, errors


def test_render_escapes_html_and_respects_length_limit():
    rows = [_row(f"T{i:03d}<x>", 60, -1, LEADER_WEAKENING) for i in range(600)]
    text = render_rs_report(rows, as_of=None, prev_as_of=None, universe_count=0, warnings=["a<b & c"])
    assert len(text) < 4096
    assert "<x>" not in text and "T000&lt;x&gt;" in text and "a&lt;b &amp; c" in text
    assert "líneas más" in text and text.rstrip().endswith("no cambia planes.</i>")
    ok, errors = validate_telegram_html(text)
    assert ok, errors


# ---------------------------------------------------------------- ledger RS


class _Conn:
    def __init__(self, log):
        self.log = log

    async def execute(self, sql, *args):
        self.log.append((sql, args))
        return "INSERT 0 1"

    async def fetch(self, sql, *args):
        self.log.append((sql, args))
        return [{"ticker": "NVDA", "quadrant": LEADER_IMPROVING}]

    def transaction(self):
        conn = self

        class _Tx:
            async def __aenter__(self):
                return conn

            async def __aexit__(self, *exc):
                return False

        return _Tx()


class _Pool:
    def __init__(self):
        self.log = []

    def acquire(self):
        conn = _Conn(self.log)

        class _Ctx:
            async def __aenter__(self):
                return conn

            async def __aexit__(self, *exc):
                return False

        return _Ctx()


def test_store_saves_additive_rows_with_nulls_and_never_touches_decision_log():
    pool = _Pool()
    store = RelativeStrengthStore(pool)
    rows = [_row("NVDA", 82, 4, LEADER_IMPROVING), _row("ALUA", reason=REASON_NO_UNDERLYING_LOCAL)]
    result = asyncio.run(
        store.save_rows(
            owner_chat_id=None,
            captured_at=datetime(2026, 11, 30, 2, 0, tzinfo=timezone.utc),  # 29/11 23:00 ART
            as_of=date(2026, 11, 27),
            universe_count=300,
            rows=rows,
        )
    )
    assert result == {"inserted": 2, "session": date(2026, 11, 29), "as_of": date(2026, 11, 27)}
    inserts = [(sql, args) for sql, args in pool.log if "INSERT INTO relative_strength_snapshots" in sql]
    assert len(inserts) == 2
    assert all("ON CONFLICT (owner_chat_id, as_of_session, protocol_version, ticker)" in sql and "DO NOTHING" in sql for sql, _ in inserts)
    alua = inserts[1][1]
    assert alua[5] == "ALUA" and alua[9] is None and alua[11] is None and alua[13] == REASON_NO_UNDERLYING_LOCAL
    assert all("decision_log" not in sql for sql, _ in pool.log)

    prev = asyncio.run(store.previous_quadrants(owner_chat_id=1, before_as_of=date(2026, 11, 27), tickers=["nvda"]))
    assert prev == {"NVDA": LEADER_IMPROVING}
    sql, args = pool.log[-1]
    assert "as_of_session < $3" in sql and "ORDER BY ticker, as_of_session DESC" in sql
    assert args[2] == date(2026, 11, 27) and args[3] == ["NVDA"]


def test_store_keys_by_market_close_not_by_run_day():
    """Un /rs de madrugada (cierre anterior) no le quita el lugar al cierre del día."""
    pool = _Pool()
    store = RelativeStrengthStore(pool)
    row = [_row("NVDA", 82, 4, LEADER_IMPROVING)]
    night = asyncio.run(store.save_rows(owner_chat_id=1, captured_at=datetime(2026, 11, 30, 4, 16, tzinfo=timezone.utc),
                                        as_of=date(2026, 11, 27), universe_count=300, rows=row))
    close = asyncio.run(store.save_rows(owner_chat_id=1, captured_at=datetime(2026, 11, 30, 21, 20, tzinfo=timezone.utc),
                                        as_of=date(2026, 11, 30), universe_count=300, rows=row))
    assert night["session"] == close["session"] == date(2026, 11, 30)      # mismo día de corrida
    args = [a for sql, a in pool.log if "INSERT INTO relative_strength_snapshots" in sql]
    assert [a[3] for a in args] == [date(2026, 11, 27), date(2026, 11, 30)]  # claves distintas


def test_store_skips_rows_without_close_date_and_previous_without_close():
    pool = _Pool()
    store = RelativeStrengthStore(pool)
    res = asyncio.run(store.save_rows(owner_chat_id=1, captured_at=datetime(2026, 11, 30, tzinfo=timezone.utc),
                                      as_of=None, universe_count=0, rows=[_row("NVDA", 82, 4, LEADER_IMPROVING)]))
    assert res["inserted"] == 0 and pool.log == []
    assert asyncio.run(store.previous_quadrants(owner_chat_id=1, before_as_of=None, tickers=["NVDA"])) == {}
    assert pool.log == []


def test_schema_is_additive_and_module_is_read_only():
    sql = rsmod.RS_SCHEMA_SQL
    assert "CREATE TABLE IF NOT EXISTS relative_strength_snapshots" in sql
    assert "UNIQUE (" not in sql   # la clave vieja (día de corrida) ya no se crea
    assert "CREATE UNIQUE INDEX IF NOT EXISTS uq_relative_strength_snapshots_close" in sql
    assert "(owner_chat_id, as_of_session, protocol_version, ticker)" in sql
    # El único ALTER/DROP es quitar constraints UNIQUE de esta misma tabla; nunca tablas, columnas ni filas.
    assert re.search(r"DROP\s+(TABLE|COLUMN|INDEX)|DELETE\s+FROM|TRUNCATE", sql, re.I) is None
    assert "contype = 'u'" in sql and "ALTER TABLE relative_strength_snapshots DROP CONSTRAINT %I" in sql
    source = (ROOT / "src/analysis/relative_strength.py").read_text(encoding="utf-8")
    script = (ROOT / "scripts/run_relative_strength.py").read_text(encoding="utf-8")
    for text in (source, script):
        assert re.search(r"(INTO|UPDATE|FROM|JOIN|TABLE)\s+decision_log", text, re.I) is None
        assert "radar_discovery_snapshots (" not in text  # no altera el ledger del radar
    assert "INSERT" not in source.split("async def load_latest_radar_universe")[1]


def test_schema_sql_is_valid_postgres():
    pglast = pytest.importorskip("pglast")
    assert len(pglast.parse_sql(rsmod.RS_SCHEMA_SQL)) == 5


# ---------------------------------------------------------------- bot


def test_bot_registers_rs_without_changing_native_menu():
    import scripts.telegram_bot as bot

    assert callable(bot.relative_strength_handler)
    assert "rs" not in {c for c, _ in bot.BOT_COMMAND_SPECS}
    help_text = bot.help_text()
    assert "<code>/rs</code>" in help_text and len(help_text) < 4096
    source = (ROOT / "scripts/telegram_bot.py").read_text(encoding="utf-8")
    assert 'CommandHandler("rs",' in source


# ---------------------------------------------------------------- mapeo CEDEAR -> USD (config)


def test_cedear_config_maps_known_tickers_and_explains_missing():
    rsmod.cedear_symbol_config.cache_clear()
    assert usd_symbol_for("DISN", "CEDEARS") == ("DIS", None)
    assert usd_symbol_for("BA.C", "ACCIONES") == ("BAC", None)      # el mapa aplica a cualquier tipo
    assert usd_symbol_for("AKO.B", "CEDEARS") == ("AKO-B", None)
    sym, reason = usd_symbol_for("CS", "CEDEARS")
    assert sym is None and "UBS" in reason
    assert usd_symbol_for("NVDA", "CEDEARS") == ("NVDA", None)        # sin entrada: mismo ticker


def test_cedear_config_file_is_consistent():
    import json

    raw = json.loads((ROOT / "config/cedear_usd_symbols.json").read_text(encoding="utf-8"))
    mapping, missing = raw["map"], raw["sin_subyacente"]
    assert mapping and missing and not set(mapping) & set(missing)
    assert all(k == k.upper() and v and v == v.upper() for k, v in mapping.items())
    assert all(isinstance(v, str) and v for v in missing.values())


def test_missing_cedear_config_falls_back_safely(monkeypatch, tmp_path):
    monkeypatch.setattr(rsmod, "CEDEAR_SYMBOLS_PATH", tmp_path / "no_existe.json")
    rsmod.cedear_symbol_config.cache_clear()
    try:
        assert usd_symbol_for("DISN", "CEDEARS") == ("DISN", None)
        assert usd_symbol_for("YPFD", "ACCIONES") == ("YPF", None)
    finally:
        rsmod.cedear_symbol_config.cache_clear()


@pytest.mark.parametrize(("v", "txt"), [(-0.4, "0"), (0.4, "0"), (-0.6, "-1"), (3.2, "+3"), (-11.0, "-11")])
def test_signed_int_never_prints_minus_zero(v, txt):
    assert rsmod.signed_int(v) == txt
