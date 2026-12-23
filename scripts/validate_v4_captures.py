"""Offline paired policy replay. Read private captures; never connect or persist plans.

Run this same script against main and the candidate, using identical JSON inputs.
The history export uses canonical get_market_candles with ts and scraped_at <=
decision_at. This compares code versions on recorded inputs; it is not an exact
reconstruction of every original production input or an investment performance test.
"""
from __future__ import annotations

import argparse
from dataclasses import fields
import hashlib
import json
import logging
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pandas as pd

from src.analysis import optimizer, stock_scans, technical, ticker_technical_report
from src.analysis.buy_triggers import _rsi_frame
from src.analysis.execution_planner import (
    build_positions_from_snapshot, build_signals_from_synthesis,
    derive_decision_intents, reconcile_funding,
)
from src.analysis.macro import MacroSnapshot, get_macro_regime
from src.analysis.opportunity_screener import run_opportunity_analysis
from src.collector.cocos_history import candles_to_frame
from src.collector.portfolio_quality import is_position_operable
from scripts.run_analysis import _portfolio_equity_total


def finite(value):
    return float(value) if value is not None and np.isfinite(value) else None


def last(series):
    return finite(series.iloc[-1]) if len(series) else None


def replay(captures_path: Path, history_path: Path) -> dict:
    captures = json.loads(captures_path.read_text(encoding="utf-8-sig"))["captures"]
    history = {c["capture_hash"]: c for c in
               json.loads(history_path.read_text(encoding="utf-8-sig"))["cases"]}
    if len({c["payload"]["owner"] for c in captures}) != 1:
        raise ValueError("exactly one owner required")
    result = {"inputs_sha256": {p.name: hashlib.sha256(p.read_bytes()).hexdigest()
                               for p in (captures_path, history_path)}, "cases": []}
    for capture in captures:
        p = capture["payload"]
        cutoff = pd.Timestamp(p["decision_at"])
        frames, technical_outputs, rsi_outputs = {}, {}, {}
        excluded_bars = 0
        for ticker, rows in history[capture["capture_hash"]]["history"].items():
            safe = []
            for row in rows:
                if pd.Timestamp(row["ts"]) > cutoff or pd.Timestamp(row["scraped_at"]) > cutoff:
                    raise ValueError("history export includes future data")
                if row.get("is_closed") is False or any(
                    row.get(key) and pd.Timestamp(row[key]) > cutoff
                    for key in ("bar_end", "available_at")
                ):
                    excluded_bars += 1
                    continue
                safe.append(row)
            frame = candles_to_frame(safe)
            if frame.empty:
                continue
            frame.attrs["cutoff"] = cutoff
            frames[ticker] = frame
            close = frame["Close"]
            feature = stock_scans.compute_features(ticker, close, frame["High"], frame["Low"], frame["Volume"])
            rsi_outputs[ticker] = {
                "score": last(technical._rsi(close)),
                "scan": feature.rsi14 if feature else None,
                "ashadow": last(_rsi_frame(close.to_frame(ticker))[ticker]),
                "chart": last(ticker_technical_report._rsi(close)),
                "bars": len(frame), "last_bar": str(frame.index[-1]),
            }
            signal = technical.analyze_ticker_from_frame(ticker, frame)
            if signal is not None:
                technical_outputs[ticker] = {key: getattr(signal, key) for key in (
                    "signal", "strength", "technical_regime", "trend_score", "reversion_score",
                    "structural_break_confirmed", "overbought_momentum")}
        macro = MacroSnapshot(**{f.name: p["macro"][f.name] for f in fields(MacroSnapshot)
                                 if f.name in p["macro"]})
        regime = get_macro_regime(macro)
        radar = run_opportunity_analysis([], [], macro, regime, no_sentiment=True, history_frames={})
        synthesis = [SimpleNamespace(**{**s, "layers": [SimpleNamespace(**x) for x in s.get("layers", [])]})
                     for s in p["signals"]]
        portfolio = p["portfolio"]
        positions = portfolio["positions"]
        cash = float(portfolio["cash_ars"])
        value = _portfolio_equity_total(positions, cash, portfolio["total_value_ars"])
        operable = [pos for pos in positions if is_position_operable(pos)
                    and pos["ticker"].upper() in technical_outputs]
        report = optimizer.run_optimizer(operable, value, cash, regime, macro.vix, synthesis, [],
                                         history_frames=frames, write_diagnostics=False)
        case = {"capture_hash": capture["capture_hash"], "decision_at": p["decision_at"],
                "vix": macro.vix, "recorded_gate": p["plan"]["gate"], "radar_gate": radar.gate_state,
                "technical": technical_outputs, "rsi": rsi_outputs,
                "excluded_unavailable_bars": excluded_bars, "history_errors": history[capture["capture_hash"]]["errors"],
                "optimizer": None}
        if report is not None:
            current = build_positions_from_snapshot(positions, value)
            decisions = derive_decision_intents(report, build_signals_from_synthesis(synthesis),
                                                current, value, report.risk_gate_state)
            plan = reconcile_funding(decisions, current, cash, value, report.risk_gate_state)
            case["optimizer"] = {
                "gate": report.risk_gate_state, "method": report.optimization.method,
                "engine": report.optimization.actual_engine, "weights": report.optimization.weights,
                "decisions": sorted((d.ticker, d.action.value) for d in decisions),
                "orders": sorted((o.ticker, o.side.value, o.quantity_est, o.amount_ars)
                                 for o in plan.sell_orders + plan.buy_orders),
                "cash_after": plan.cash_after, "fee_buy_ars": plan.fee_buy_ars,
                "fee_sell_ars": plan.fee_sell_ars,
            }
        result["cases"].append(case)
    return result


def compare_runs(baseline: dict, candidate: dict) -> dict:
    if baseline["inputs_sha256"] != candidate["inputs_sha256"]:
        raise ValueError("different replay inputs")
    left = {c["capture_hash"]: c for c in baseline["cases"]}
    right = {c["capture_hash"]: c for c in candidate["cases"]}
    if left.keys() != right.keys():
        raise ValueError("different capture sets")
    summary = {"captures": len(left), "optimizer_evaluable": 0, "optimizer_identical": 0,
               "orders_identical": 0, "technical_identical": 0, "radar_gate_changes": 0,
               "rsi_cases": 0, "rsi_score_changes": 0, "rsi_scan_changes": 0,
               "rsi_scan_zone_changes": 0, "rsi_ashadow_changes": 0, "rsi_chart_changes": 0,
               "candidate_rsi_disagreements": 0, "max_weight_difference": 0.0,
               "optimizer_unavailable": [], "changed_radar_captures": [],
               "oldest": min(c["decision_at"] for c in left.values()),
               "newest": max(c["decision_at"] for c in left.values())}
    def zone(v):
        return "MISSING" if v is None else "LOW" if v < 30 else "HIGH" if v > 70 else "NEUTRAL"
    for key, a in left.items():
        b = right[key]
        summary["technical_identical"] += a["technical"] == b["technical"]
        if a["radar_gate"] != b["radar_gate"]:
            summary["radar_gate_changes"] += 1
            summary["changed_radar_captures"].append({"decision_at": a["decision_at"],
                "vix": a["vix"], "before": a["radar_gate"], "after": b["radar_gate"]})
        ao, bo = a["optimizer"], b["optimizer"]
        if ao is None or bo is None:
            summary["optimizer_unavailable"].append(key)
        else:
            summary["optimizer_evaluable"] += 1
            summary["optimizer_identical"] += ao == bo
            summary["orders_identical"] += ao["orders"] == bo["orders"]
            if ao["weights"].keys() != bo["weights"].keys():
                raise ValueError("optimizer universes differ")
            summary["max_weight_difference"] = max(summary["max_weight_difference"],
                max((abs(ao["weights"][t] - bo["weights"][t]) for t in ao["weights"]), default=0))
        if a["rsi"].keys() != b["rsi"].keys():
            raise ValueError("RSI universes differ")
        for ticker, ar in a["rsi"].items():
            br = b["rsi"][ticker]
            summary["rsi_cases"] += 1
            for kind in ("score", "scan", "ashadow", "chart"):
                summary[f"rsi_{kind}_changes"] += ar[kind] != br[kind]
            summary["rsi_scan_zone_changes"] += zone(ar["scan"]) != zone(br["scan"])
            summary["candidate_rsi_disagreements"] += len({br[k] for k in ("score", "scan", "chart")}) != 1
    return summary


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--captures", type=Path)
    parser.add_argument("--history", type=Path)
    parser.add_argument("--compare", type=Path, nargs=2, metavar=("BASELINE", "CANDIDATE"))
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    logging.basicConfig(level=logging.ERROR)
    if args.compare:
        data = compare_runs(*(json.loads(p.read_text(encoding="utf-8")) for p in args.compare))
    else:
        if not args.captures or not args.history:
            parser.error("replay requires --captures and --history")
        data = replay(args.captures, args.history)
    args.output.write_text(json.dumps(data, ensure_ascii=False, sort_keys=True, allow_nan=False, indent=2), encoding="utf-8")
    print(json.dumps(data if args.compare else {"cases": len(data["cases"]),
          "optimizer_evaluable": sum(c["optimizer"] is not None for c in data["cases"])}))
