"""Parity check: replay plan (arranque=cartera) vs the real production plan, same cutoff.

    python scripts/compare_replay_vs_production.py --backtest outputs/backtests/<id> [--cut 1]

Read-only. For the chosen replay cut it loads the plan the replay built and the
first production execution_plan of the same owner created within
``--window-minutes`` after the cutoff, and compares executable orders.

Rule (fixed 29/11/2026, before looking at any result):
- same set of (ticker, side) executable orders, and
- every matched amount within +-10% of production (``--tolerance``).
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
WINDOW_MINUTES = 30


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
                               amount_ars=float(order.get("amount_ars") or 0.0)))
    return orders


def compare_orders(replay: list[dict], production: list[dict], tolerance: float = TOLERANCE) -> dict:
    def index(orders):
        out: dict[tuple, float] = {}
        for o in orders:
            key = (o["ticker"].upper(), o["side"].upper())
            out[key] = out.get(key, 0.0) + float(o["amount_ars"] or 0.0)
        return out

    r, p = index(replay), index(production)
    matched, out_of_tolerance = [], []
    for key in sorted(r.keys() & p.keys()):
        diff = abs(r[key] - p[key]) / max(abs(p[key]), 1.0)
        row = dict(ticker=key[0], side=key[1], replay_ars=round(r[key], 2),
                   production_ars=round(p[key], 2), rel_diff=round(diff, 4))
        matched.append(row)
        if diff > tolerance:
            out_of_tolerance.append(row)
    only_replay = [dict(ticker=k[0], side=k[1], amount_ars=round(r[k], 2)) for k in sorted(r.keys() - p.keys())]
    only_production = [dict(ticker=k[0], side=k[1], amount_ars=round(p[k], 2)) for k in sorted(p.keys() - r.keys())]
    ok = not (only_replay or only_production or out_of_tolerance)
    return dict(
        status="PARITY_OK" if ok else "PARITY_FAIL",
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
            SELECT ticker, side, amount_ars::float8 AS amount_ars, is_executable, was_blocked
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
    executable = [dict(ticker=r["ticker"], side=r["side"], amount_ars=r["amount_ars"])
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


def evaluate(trace: dict, production: dict, tolerance: float) -> dict:
    if (trace.get("engine_kwargs") or {}).get("no_radar") is not True:
        return dict(status="NOT_EVALUABLE", reason="El corte no es arranque=cartera (no_radar no esta activo).")
    if not trace.get("main_completed"):
        return dict(status="NOT_EVALUABLE", reason=f"El corte del replay fallo: {trace.get('error')}")
    if production["plan"] is None:
        return dict(status="NOT_EVALUABLE", reason="No hay execution_plan de produccion en la ventana del corte.")
    result = compare_orders(replay_orders(replay_plan(trace)), production["orders"], tolerance)
    replay_gate = (replay_plan(trace) or {}).get("gate")
    result.update(cutoff_art=trace.get("cutoff_art"), production_plan=production["plan"],
                  production_blocked=production["blocked"],
                  inputs=compare_inputs(trace, production["snapshot"]),
                  # Macro is an input too: a different gate explains different orders.
                  gate=dict(replay=replay_gate, production=production["plan"].get("gate"),
                            same=replay_gate == production["plan"].get("gate")),
                  macro_lineage={k: v.get("status") for k, v in (trace.get("macro_lineage") or {}).items()})
    return result


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--backtest", required=True, type=Path)
    parser.add_argument("--cut", type=int, default=1)
    parser.add_argument("--tolerance", type=float, default=TOLERANCE)
    parser.add_argument("--window-minutes", type=int, default=WINDOW_MINUTES)
    args = parser.parse_args()

    job = json.loads((args.backtest / "job.json").read_text(encoding="utf-8"))
    trace = replay_cut(args.backtest, args.cut)
    cutoff = datetime.fromisoformat(trace["cutoff_art"])
    dsn = os.environ.get("DATABASE_URL")
    if not dsn:
        from src.core.config import get_config
        dsn = get_config().database.url
    production = asyncio.run(load_production(dsn, job.get("owner"), cutoff, args.window_minutes))
    result = evaluate(trace, production, args.tolerance)
    out = args.backtest / f"parity_cut_{args.cut:03d}.json"
    out.write_text(json.dumps(result, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    print(json.dumps(result, ensure_ascii=False, indent=2, default=str))
    print(f"\n{result['status']} -> {out}")
    return {"PARITY_OK": 0, "PARITY_FAIL": 1}.get(result["status"], 2)


if __name__ == "__main__":
    raise SystemExit(main())
