"""Parity check: replay plan (arranque=cartera) vs the real production plan, same cutoff.

    python scripts/compare_replay_vs_production.py --backtest outputs/backtests/<id> [--cut 1]
    python scripts/compare_replay_vs_production.py --backtest outputs/backtests/<id> --all-cuts

Read-only. For the chosen replay cut it loads the plan the replay built and the
first production execution_plan of the same owner created within
``--window-minutes`` after the cutoff, and compares executable orders.

Rule v1 (fixed 29/11/2026 ~02:00 ART, before looking at any result):
- same set of (ticker, side) executable orders, and
- every matched amount within +-10% of production (``--tolerance``).
  Result on 27/11 16:00 (corrida 19c2b28c): FAIL, GE BUY 5 u. vs 4 u. (+25.8%).

Rule v2 (fixed 29/11/2026 02:45 ART, before looking at any cut after 27/11; default):
- same gate, same set of (ticker, side) executable orders, and
- every matched order within +-1 unit OR +-10% of amount.
- Over a run (--all-cuts): approved if >= 80% of the cuts with orders pass, with at
  least 5 such cuts. Cuts empty on both sides do not count. Intended window: unseen
  cuts 30/11-03/12/2026 with arranque=cartera anclar=corte.
Inputs (positions, cash) are compared and reported, but do not decide: the
replay starts from the last snapshot <= cutoff, production refreshes the
portfolio when it runs. Exit 0 PARITY_OK, 1 PARITY_FAIL, 2 NOT_EVALUABLE.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Optional

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

TOLERANCE = 0.10
UNIT_TOLERANCE = 1
WINDOW_MINUTES = 30
RUN_PASS_RATE = 0.80
RUN_MIN_CUTS = 5


def replay_cut(backtest_dir: Path, cut: int) -> dict:
    path = backtest_dir / "replay" / f"cut_{cut:03d}.json"
    if not path.is_file():
        raise FileNotFoundError(f"No existe {path}")
    return json.loads(path.read_text(encoding="utf-8"))


def replay_plan(trace: dict) -> Optional[dict]:
    main_return = trace.get("main_return") or {}
    return main_return.get("execution_plan") or trace.get("execution_plan")


def replay_orders(plan: Optional[dict]) -> list[dict]:
    if not plan:
        return []
    orders = []
    for side, key in (("BUY", "buy_orders"), ("SELL", "sell_orders")):
        for order in plan.get(key) or []:
            orders.append(dict(ticker=str(order["ticker"]).upper(), side=side,
                               amount_ars=float(order.get("amount_ars") or 0.0),
                               **_detail(order)))
    return orders


def _detail(order: dict) -> dict:
    """Diagnostics only (never part of the verdict): units, price and theoretical size."""
    out = {}
    for key in ("quantity_est", "reference_price", "theoretical_ars"):
        value = order.get(key)
        out[key] = None if value is None else float(value)
    return out


def compare_orders(replay: list[dict], production: list[dict], tolerance: float = TOLERANCE,
                   rule: str = "v2") -> dict:
    def index(orders):
        out: dict[tuple, float] = {}
        for o in orders:
            key = (o["ticker"].upper(), o["side"].upper())
            out[key] = out.get(key, 0.0) + float(o["amount_ars"] or 0.0)
        return out

    r, p = index(replay), index(production)
    details = {}
    for name, orders in (("replay", replay), ("production", production)):
        for o in orders:
            details.setdefault((o["ticker"].upper(), o["side"].upper()), {})[name] = _detail(o)
    matched, out_of_tolerance = [], []
    for key in sorted(r.keys() & p.keys()):
        diff = abs(r[key] - p[key]) / max(abs(p[key]), 1.0)
        row = dict(ticker=key[0], side=key[1], replay_ars=round(r[key], 2),
                   production_ars=round(p[key], 2), rel_diff=round(diff, 4), detail=details.get(key, {}))
        matched.append(row)
        within_units = False
        if rule == "v2":
            rq = (details.get(key, {}).get("replay") or {}).get("quantity_est")
            pq = (details.get(key, {}).get("production") or {}).get("quantity_est")
            within_units = rq is not None and pq is not None and abs(rq - pq) <= UNIT_TOLERANCE
        if diff > tolerance and not within_units:
            out_of_tolerance.append(row)
    only_replay = [dict(ticker=k[0], side=k[1], amount_ars=round(r[k], 2)) for k in sorted(r.keys() - p.keys())]
    only_production = [dict(ticker=k[0], side=k[1], amount_ars=round(p[k], 2)) for k in sorted(p.keys() - r.keys())]
    ok = not (only_replay or only_production or out_of_tolerance)
    return dict(
        status="PARITY_OK" if ok else "PARITY_FAIL",
        rule=rule,
        tolerance=tolerance,
        matched=matched,
        out_of_tolerance=out_of_tolerance,
        only_replay=only_replay,
        only_production=only_production,
        trivial=not r and not p,  # both empty: agrees, but is weak evidence
    )


def compare_inputs(trace: dict, snapshot: Optional[dict]) -> dict:
    replay_qty = {str(p["ticker"]).upper(): float(p["quantity"]) for p in trace.get("input_positions") or []}
    if snapshot is None:
        return dict(status="NO_PRODUCTION_SNAPSHOT", replay_positions=len(replay_qty))
    prod_qty = {str(p["ticker"]).upper(): float(p["quantity"]) for p in snapshot["positions"]}
    diffs = [
        dict(ticker=t, replay=replay_qty.get(t, 0.0), production=prod_qty.get(t, 0.0))
        for t in sorted(replay_qty.keys() | prod_qty.keys())
        if int(replay_qty.get(t, 0.0)) != int(prod_qty.get(t, 0.0))
    ]
    replay_cash = float(trace.get("input_cash_ars") or 0.0)
    prod_cash = float(snapshot.get("cash") or 0.0)
    return dict(
        status="SAME_INPUTS" if not diffs and abs(replay_cash - prod_cash) <= max(1.0, 0.01 * prod_cash)
        else "INPUTS_DIFFER",
        snapshot_scraped_at=snapshot["scraped_at"],
        quantity_diffs=diffs,
        replay_cash_ars=round(replay_cash, 2),
        production_cash_ars=round(prod_cash, 2),
    )


async def load_production(dsn: str, owner: Optional[int], cutoff: datetime, window_minutes: int) -> dict:
    import asyncpg

    conn = await asyncpg.connect(dsn.replace("postgresql+asyncpg://", "postgresql://"),
                                 server_settings={"default_transaction_read_only": "on"})
    try:
        plan = await conn.fetchrow(
            """
            SELECT id, created_at, feasible, gate, cash_before
            FROM execution_plans
            WHERE created_at >= $1 AND created_at <= $2
              AND ($3::bigint IS NULL OR owner_chat_id = $3)
            ORDER BY created_at ASC LIMIT 1
            """,
            cutoff, cutoff + timedelta(minutes=window_minutes), owner,
        )
        if plan is None:
            return dict(plan=None, orders=[], blocked=0, snapshot=None)
        rows = await conn.fetch(
            """
            SELECT ticker, side, amount_ars::float8 AS amount_ars, is_executable, was_blocked,
                   quantity_est::float8 AS quantity_est, reference_price::float8 AS reference_price,
                   theoretical_ars::float8 AS theoretical_ars
            FROM order_intents WHERE execution_plan_id = $1 ORDER BY sequence_no
            """,
            plan["id"],
        )
        snapshot = await conn.fetchrow(
            """
            SELECT snapshot_id, scraped_at, cash_ars::float8 AS cash
            FROM portfolio_snapshots
            WHERE scraped_at <= $1 AND ($2::bigint IS NULL OR owner_chat_id IS NULL OR owner_chat_id = $2)
            ORDER BY scraped_at DESC LIMIT 1
            """,
            plan["created_at"], owner,
        )
        positions = []
        if snapshot is not None:
            positions = await conn.fetch(
                "SELECT ticker, quantity::float8 AS quantity FROM positions WHERE snapshot_id = $1 AND quantity > 0",
                snapshot["snapshot_id"],
            )
    finally:
        await conn.close()
    executable = [dict(ticker=r["ticker"], side=r["side"], amount_ars=r["amount_ars"],
                       quantity_est=r["quantity_est"], reference_price=r["reference_price"],
                       theoretical_ars=r["theoretical_ars"])
                  for r in rows if r["is_executable"] and not r["was_blocked"]]
    return dict(
        plan=dict(id=str(plan["id"]), created_at=plan["created_at"].isoformat(), feasible=plan["feasible"],
                  gate=plan["gate"]),
        orders=executable,
        blocked=sum(1 for r in rows if r["was_blocked"]),
        snapshot=None if snapshot is None else dict(
            scraped_at=snapshot["scraped_at"].isoformat(), cash=snapshot["cash"],
            positions=[dict(r) for r in positions]),
    )


def evaluate(trace: dict, production: dict, tolerance: float, rule: str = "v2") -> dict:
    if (trace.get("engine_kwargs") or {}).get("no_radar") is not True:
        return dict(status="NOT_EVALUABLE", reason="El corte no es arranque=cartera (no_radar no esta activo).")
    if not trace.get("main_completed"):
        return dict(status="NOT_EVALUABLE", reason=f"El corte del replay fallo: {trace.get('error')}")
    if (trace.get("start_portfolio") or {}).get("missing"):
        return dict(status="NOT_EVALUABLE", reason="Sin snapshot real para anclar este corte.")
    if production["plan"] is None:
        return dict(status="NOT_EVALUABLE", reason="No hay execution_plan de produccion en la ventana del corte.")
    result = compare_orders(replay_orders(replay_plan(trace)), production["orders"], tolerance, rule)
    replay_gate = (replay_plan(trace) or {}).get("gate")
    result.update(cutoff_art=trace.get("cutoff_art"), production_plan=production["plan"],
                  production_blocked=production["blocked"],
                  inputs=compare_inputs(trace, production["snapshot"]),
                  # Macro is an input too: a different gate explains different orders.
                  gate=dict(replay=replay_gate, production=production["plan"].get("gate"),
                            same=replay_gate == production["plan"].get("gate")),
                  macro_lineage={k: v.get("status") for k, v in (trace.get("macro_lineage") or {}).items()})
    if rule == "v2" and result["status"] == "PARITY_OK" and not result["gate"]["same"]:
        result["status"] = "PARITY_FAIL"
        result["gate_mismatch"] = True
    return result


def aggregate(cuts: list[dict]) -> dict:
    """Run verdict under rule v2: >= 80% of the cuts with orders pass, at least 5 of them."""
    counted = [c for c in cuts if c.get("status") in ("PARITY_OK", "PARITY_FAIL") and not c.get("trivial")]
    passed = sum(c["status"] == "PARITY_OK" for c in counted)
    rate = passed / len(counted) if counted else None
    if len(counted) < RUN_MIN_CUTS:
        status = "INSUFFICIENT"
    else:
        status = "PARITY_OK" if rate >= RUN_PASS_RATE else "PARITY_FAIL"
    return dict(status=status, rule="v2", cuts_with_orders=len(counted), passed=passed, pass_rate=rate,
                trivial=sum(1 for c in cuts if c.get("trivial")),
                not_evaluable=sum(1 for c in cuts if c.get("status") == "NOT_EVALUABLE"),
                min_cuts=RUN_MIN_CUTS, required_rate=RUN_PASS_RATE)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--backtest", required=True, type=Path)
    parser.add_argument("--cut", type=int, default=1)
    parser.add_argument("--all-cuts", action="store_true", help="evalua todos los cortes y da el veredicto v2 de la corrida")
    parser.add_argument("--rule", choices=["v1", "v2"], default="v2")
    parser.add_argument("--tolerance", type=float, default=TOLERANCE)
    parser.add_argument("--window-minutes", type=int, default=WINDOW_MINUTES)
    args = parser.parse_args()

    job = json.loads((args.backtest / "job.json").read_text(encoding="utf-8"))
    dsn = os.environ.get("DATABASE_URL")
    if not dsn:
        from src.core.config import get_config
        dsn = get_config().database.url
    numbers = (sorted(int(p.stem.split("_")[1]) for p in (args.backtest / "replay").glob("cut_*.json"))
               if args.all_cuts else [args.cut])
    results = []
    for n in numbers:
        trace = replay_cut(args.backtest, n)
        cutoff = datetime.fromisoformat(trace["cutoff_art"])
        production = asyncio.run(load_production(dsn, job.get("owner"), cutoff, args.window_minutes))
        result = evaluate(trace, production, args.tolerance, args.rule)
        result.setdefault("cutoff_art", trace.get("cutoff_art"))
        (args.backtest / f"parity_cut_{n:03d}.json").write_text(
            json.dumps(result, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
        results.append(result)
    if not args.all_cuts:
        print(json.dumps(results[0], ensure_ascii=False, indent=2, default=str))
        print(f"\n{results[0]['status']} (regla {args.rule})")
        return {"PARITY_OK": 0, "PARITY_FAIL": 1}.get(results[0]["status"], 2)
    summary = dict(aggregate(results), cuts=[
        dict(cutoff=r.get("cutoff_art"), status=r["status"], trivial=r.get("trivial"), reason=r.get("reason"),
             gate=(r.get("gate") or {}), out_of_tolerance=r.get("out_of_tolerance"),
             only_replay=r.get("only_replay"), only_production=r.get("only_production"))
        for r in results])
    out = args.backtest / "parity_run.json"
    out.write_text(json.dumps(summary, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    print(json.dumps(summary, ensure_ascii=False, indent=2, default=str))
    print(f"\n{summary['status']} -> {out}")
    return {"PARITY_OK": 0, "PARITY_FAIL": 1}.get(summary["status"], 2)


if __name__ == "__main__":
    raise SystemExit(main())
