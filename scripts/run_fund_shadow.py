#!/usr/bin/env python
"""CLI del Fondo Sombra USD (cartera FICTICIA).

  python scripts/run_fund_shadow.py init
  python scripts/run_fund_shadow.py plan  ruta/al/plan.json
  python scripts/run_fund_shadow.py run   [--until 2026-12-04]
  python scripts/run_fund_shadow.py gems  [--print]        (requiere SEC_USER_AGENT="Nombre email")
  python scripts/run_fund_shadow.py x add "https://x.com/usuario/status/123 texto opcional"
  python scripts/run_fund_shadow.py x inbox
  python scripts/run_fund_shadow.py pm    [--account AGENTS_100]
  python scripts/run_fund_shadow.py watch
  python scripts/run_fund_shadow.py report [--week 2026-W49] [--print]
  python scripts/run_fund_shadow.py status

Opciones globales: --config, --prices-csv CARPETA (precios offline), --now ISO (reloj simulado).
"""
from __future__ import annotations

import argparse
import json
import sys
from datetime import date, datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from src.fund_shadow.config import load_config  # noqa: E402
from src.fund_shadow.cronista import status_text, weekly_report  # noqa: E402
from src.fund_shadow.engine import FundEngine  # noqa: E402
from src.fund_shadow.jobs import write_weekly_report  # noqa: E402
from src.fund_shadow.models import NY  # noqa: E402
from src.fund_shadow.gems import report_md as gems_report_md  # noqa: E402
from src.fund_shadow.gems import run_gems  # noqa: E402
from src.fund_shadow.pm import format_pm, run_pm  # noqa: E402
from src.fund_shadow.sec import HttpSecSource  # noqa: E402
from src.fund_shadow.prices import CsvPriceProvider, YFinanceProvider  # noqa: E402
from src.fund_shadow.store import Store  # noqa: E402
from src.fund_shadow.vigia import format_alerts, watch  # noqa: E402
from src.fund_shadow.xdesk import format_ingest, ingest, process_inbox  # noqa: E402


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="Fondo Sombra USD — cartera ficticia")
    ap.add_argument("--config", default=str(ROOT / "config/fund_shadow.json"))
    ap.add_argument("--prices-csv", type=Path, help="carpeta con CSV de precios (sin red)")
    ap.add_argument("--now", help="reloj simulado ISO con zona, p. ej. 2026-12-01T18:00:00-05:00")
    ap.add_argument("--db", help="ruta alternativa de la base (pruebas sin tocar el fondo real)")
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("init")
    p = sub.add_parser("plan")
    p.add_argument("path", type=Path)
    r = sub.add_parser("run")
    r.add_argument("--until", type=date.fromisoformat)
    r.add_argument("--no-sync", action="store_true")
    gp = sub.add_parser("gems")
    gp.add_argument("--print", action="store_true")
    xp = sub.add_parser("x")
    xp.add_argument("action", choices=["add", "inbox"])
    xp.add_argument("text", nargs="?")
    pmp = sub.add_parser("pm")
    pmp.add_argument("--account", action="append")
    sub.add_parser("watch")
    rep = sub.add_parser("report")
    rep.add_argument("--week")
    rep.add_argument("--print", action="store_true")
    sub.add_parser("status")
    sub.add_parser("runs", help="últimas llamadas a agentes: estado, tokens y error")
    tp = sub.add_parser("technical", help="cruce con el technical desk: cómo resuelven sus debates vs el PM de reglas")
    tp.add_argument("--glob", action="append", help="evaluation.json del desk (reemplaza los de la config)")
    a = ap.parse_args(argv)

    cfg = load_config(a.config)
    db = Path(a.db or cfg.db_path)
    if not db.is_absolute():
        db = ROOT / db
    cfg = cfg.model_copy(update={"db_path": str(db)})
    provider = CsvPriceProvider(a.prices_csv) if a.prices_csv else YFinanceProvider()
    clock = (lambda: datetime.fromisoformat(a.now)) if a.now else (lambda: datetime.now(NY))
    eng = FundEngine(cfg, Store(cfg.db_path), provider, clock)

    if a.cmd == "init":
        print("cuentas creadas:", eng.init_accounts() or "ninguna (ya existían)")
    elif a.cmd == "plan":
        eng.init_accounts()
        res = eng.apply_plan(json.loads(a.path.read_text(encoding="utf-8-sig")))
        print(json.dumps(res, indent=2, ensure_ascii=False, default=str))
        return 0 if res["status"] in ("APPLIED", "ALREADY_APPLIED") else 2
    elif a.cmd == "run":
        eng.init_accounts()
        out = eng.run(until=a.until, sync=not a.no_sync)
        print(json.dumps({k: v for k, v in out.items() if k != "synced"}, indent=2, default=str))
        if out.get("synced") and out["synced"]["errors"]:
            print("errores de precios:", out["synced"]["errors"])
        print(status_text(eng.store, cfg))
        return 3 if out.get("blocked") else 0
    elif a.cmd == "gems":
        eng.init_accounts()
        g = cfg.gems
        cache = Path(g.cache_dir) if Path(g.cache_dir).is_absolute() else ROOT / g.cache_dir
        res = run_gems(eng, HttpSecSource(cache, g.sec_user_agent_env, g.cache_max_age_days))
        if res["status"] not in ("OK", "ALREADY_RUN"):
            print(res)
            return 5
        md = gems_report_md(eng.store, res["run_id"])
        out = Path(cfg.db_path).parent / "gems" / f"{res['run_id']}.md"
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(md, encoding="utf-8")
        print(md if a.print else f"{res}\nfichas: {out}")
    elif a.cmd == "x":
        g = cfg.gems
        cache = Path(g.cache_dir) if Path(g.cache_dir).is_absolute() else ROOT / g.cache_dir
        sec = HttpSecSource(cache, g.sec_user_agent_env, g.cache_max_age_days)
        if a.action == "add":
            print(format_ingest(ingest(eng, a.text or "", "cli", sec)))
        else:
            res = process_inbox(eng, sec)
            print("\n\n".join(format_ingest(r) for r in res) or "bandeja vacía")
    elif a.cmd == "pm":
        eng.init_accounts()
        accs = a.account or list(cfg.pm.assignments)
        results = [run_pm(eng, acc) for acc in accs]
        print(format_pm(results))
        return 0 if all(r["status"] in ("VALID", "ALREADY_APPLIED", "NO_ASSIGNMENT") for r in results) else 4
    elif a.cmd == "watch":
        print(format_alerts(watch(eng)) or "sin alertas nuevas")
    elif a.cmd == "report":
        if a.print:
            print(weekly_report(eng.store, cfg, a.week, clock()))
        else:
            print(write_weekly_report(eng, a.week))
    elif a.cmd == "status":
        print(status_text(eng.store, cfg))
    elif a.cmd == "technical":
        from src.fund_shadow.technical import load_debates, scorecard, scorecard_md
        debates = load_debates(a.glob or cfg.technical.eval_globs, ROOT)
        if not debates:
            print("no hay debates del technical desk:", a.glob or cfg.technical.eval_globs)
            return 6
        sc = scorecard(eng, debates)
        md = scorecard_md(sc)
        out = Path(cfg.db_path).parent / "technical" / f"scorecard_{clock().strftime('%Y%m%dT%H%M%S')}.md"
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(md, encoding="utf-8")
        (out.with_suffix(".json")).write_text(json.dumps(sc, indent=2, ensure_ascii=False, default=str),
                                               encoding="utf-8")
        print(md)
        print(f"salidas: {out}")
    elif a.cmd == "runs":
        rows = eng.store.q("SELECT ts, account_id, agent, mode, model_resolved, status, finish_reason, attempts, "
                           "tokens_in, tokens_out, elapsed_ms, error FROM agent_runs ORDER BY id DESC LIMIT 10")
        for r in rows:
            print(" | ".join(str(r[k]) for k in r.keys()))
        if not rows:
            print("sin corridas de agentes")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
