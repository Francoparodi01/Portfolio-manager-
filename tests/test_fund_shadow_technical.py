"""Cruce con el technical desk: el PM sólo ve predicciones pasadas, nunca resultados."""
from __future__ import annotations

import json
from datetime import date

from src.fund_shadow.config import TechnicalConfig
from src.fund_shadow.pm import build_packet
from src.fund_shadow.technical import load_debates, scorecard, scorecard_md, view_for
from tests.test_fund_shadow_pm import MON, build


def _row(role, tf, direction, status, scenario="PRIMARY", **kw):
    return {"role": role, "timeframe": tf, "scenario": scenario, "direction": direction, "family": "CONSENSUS",
            "confirmation": "GT 100", "invalidation": "LT 90", "targets": ["120"], "horizon_sessions": 10,
            "status": status, "detail": {"final": True, "secret_future": "no debe filtrarse"}, **kw}


def _debate(ticker, cutoff, rows, data_through="2026-11-27", move=5.0):
    return {"debate": f"{ticker}-{cutoff}", "ticker": ticker, "cutoff": cutoff, "data_through": data_through,
            "move_pct": move, "prompt_version": "v3.1", "rows": rows}


def _write(path, debates):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps({"debates": debates}), encoding="utf-8")


def _desk(tmp_path):
    _write(tmp_path / "desk" / "a" / "evaluation.json", [
        _debate("NVDA", "2026-11-20", [_row("moderator", "D", "BULLISH", "CONFIRMED_NO_TARGETS"),
                                       _row("elliott", "D", "BULLISH", "CONFIRMED"),
                                       _row("wyckoff", "D", None, "ABSTAIN", scenario="ABSTAIN")], "2026-11-25"),
        _debate("NVDA", "2026-12-03", [_row("moderator", "D", "BEARISH", "IMMATURE")]),  # posterior a la decisión
        _debate("AMD", "2026-11-26", [_row("moderator", "D", "BEARISH", "INVALIDATED_BEFORE_CONFIRMATION")]),
    ])
    # el mismo debate re-evaluado con datos más nuevos: gana éste
    _write(tmp_path / "desk" / "b" / "evaluation.json", [
        _debate("NVDA", "2026-11-20", [_row("moderator", "D", "BULLISH", "TARGET_1_REACHED"),
                                       _row("elliott", "D", "BULLISH", "CONFIRMED")], "2026-11-27")])
    # formato viejo: sin 'ticker' (sale del nombre) y uno sin corte (se ignora)
    old = _debate("VRT", "2026-11-24", [_row("moderator", "W", "BULLISH", "EXPIRED_UNCONFIRMED")])
    del old["ticker"]
    broken = _debate("VRT", "2026-11-24", [])
    del broken["cutoff"]
    broken["debate"] = "VRT-sin-corte"
    _write(tmp_path / "desk" / "c" / "evaluation.json", [old, broken])
    return [str(tmp_path / "desk" / "*" / "evaluation.json")]


def test_view_is_point_in_time_and_hides_outcomes(tmp_path):
    debates = load_debates(_desk(tmp_path))
    assert len(debates) == 4 and {d["ticker"] for d in debates} == {"NVDA", "AMD", "VRT"}
    v = view_for(debates, "NVDA", MON, max_age_days=10)
    assert v["cutoff"] == "2026-11-20"  # el de 2026-12-03 es futuro
    assert v["moderator"]["D"]["direction"] == "BULLISH"
    text = json.dumps(v)
    assert "status" not in text and "TARGET" not in text and "secret_future" not in text and "move_pct" not in text
    assert view_for(debates, "NVDA", date(2026, 12, 10), max_age_days=10)["cutoff"] == "2026-12-03"
    assert view_for(debates, "NVDA", date(2026, 11, 19), max_age_days=10) is None
    assert view_for(debates, "NVDA", date(2027, 1, 30), max_age_days=10) is None  # viejo


def test_packet_carries_technical_view(tmp_path):
    eng, clock = build(tmp_path)
    eng.cfg = eng.cfg.model_copy(update={"technical": TechnicalConfig(eval_globs=_desk(tmp_path))})
    pk = build_packet(eng, "AGENTS_100", clock.now)
    by = {c["symbol"]: c for c in pk["candidates"]}
    assert by["NVDA"]["technical"]["moderator"]["D"]["direction"] == "BULLISH"
    assert by["AMD"]["technical"]["moderator"]["D"]["direction"] == "BEARISH"
    assert by["VRT"]["technical"]["moderator"]["W"]["direction"] == "BULLISH"
    eng.cfg = eng.cfg.model_copy(update={"technical": TechnicalConfig(eval_globs=_desk(tmp_path), feed_pm=False)})
    assert all("technical" not in c for c in build_packet(eng, "AGENTS_100", clock.now)["candidates"])


def test_scorecard_resolves_and_crosses_rules(tmp_path):
    eng, _ = build(tmp_path)
    sc = scorecard(eng, load_debates(_desk(tmp_path)))
    s = sc["summary"]
    assert s["moderator_calls"] == 4 and s["hits"] == 1 and s["errors"] == 1 and s["open"] == 1
    assert s["expired"] == 1
    assert all(r["rules"] in ("COMPRA", "NO_COMPRA", "SIN_DATOS") for r in sc["rows"])
    md = scorecard_md(sc)
    assert "Muestra chica" in md and "| NVDA | 2026-11-20 | D | BULLISH | ACIERTO |" in md
