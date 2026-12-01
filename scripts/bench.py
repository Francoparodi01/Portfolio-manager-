"""Banco de pruebas estándar: corre una hipótesis de compra con la metodología fija (research/bench/core.py).

    python scripts/bench.py lowvol_252                       # principal (0,75%) + C3 (1%) + veredicto
    python scripts/bench.py momentum_12_1                    # control: tiene que dar el mismo 8,6% que v5
    python scripts/bench.py momentum_12_1 --costo 0 --diagnostico   # prima bruta (informativo, no decide)
    python scripts/bench.py lowvol_252 --reps 2000           # bootstrap más corto
    python scripts/bench.py lowvol_252 --actuales            # suma la corrida con integrantes actuales (sesgo)

Usa la caché de precios de v5 (outputs/v5/local/close.pkl). Si no existe, la baja (`--refresh` la rehace).
Guarda outputs/bench/<hipótesis>/<fecha>-<commit>/resultado.json y rebalanceos.csv.
"""
from __future__ import annotations

import argparse
from datetime import datetime
import json
import os
from pathlib import Path
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from research.bench import core as B  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]


def fmt(res: dict) -> str:
    out = [f"\n== {res['hypothesis']} ({res['version']}, {res['kind']}) · {res['universe']} · costo {res['cost_side']:.2%} "
           f"· {res['rebalances']} rebalanceos · {res['avg_names']:.0f} papeles · rotación/año "
           f"{res['turnover_per_year']['STRAT']:.1f}× · postergadas {res['deferred']['STRAT']}"]
    if res.get("coverage"):
        cv, sc = res["coverage"], res.get("coverage_scored") or {}
        out.append(f"   cobertura con precio: mínima {cv['min']:.1%}, mediana {cv['median']:.1%}"
                   + (f" · con historia para el puntaje: mínima {sc['min']:.1%}, mediana {sc['median']:.1%}" if sc else ""))
    for per in ("full", "p1", "p2"):
        p = res["summary"][per]
        out.append(f"   {per:4} {p['from']}→{p['to']}  " + "  ".join(
            f"{'STRAT' if k == 'MOM' else k} {p[k]['cagr']:+.1%} dd {p[k]['max_dd']:+.1%} "
            f"sh {p[k]['sharpe'] or 0:.2f} ca {p[k]['calmar'] or 0:.2f}"
            for k in ("MOM", "EW", "MIX", "SPY")))
    c = res["criteria"]
    if res["kind"] == "riesgo":
        c1 = (f"Sharpe vs EW {c['sharpe_excess_vs_ew']:+.2f}; p1 {c['sharpe_excess_p1']:+.2f}, "
              f"p2 {c['sharpe_excess_p2']:+.2f}")
    else:
        c1 = f"CAGR vs EW {c['excess_vs_ew']:+.1%}; p1 {c['excess_p1']:+.1%}, p2 {c['excess_p2']:+.1%}"
    out.append(f"   C1 {'✅' if c['C1'] else '❌'} ({c1}) · C2 {'✅' if c['C2'] else '❌'} · C2b {'✅' if c['C2b'] else '❌'}")
    rec = res.get("recent")
    if rec:
        cols = [c for c in ("1m", "3m", "6m", "12m", "ytd") if c in rec.get("SPY", {})]
        out.append(f"   cómo viene al {rec['as_of']} (informativo, no decide): " + " · ".join(
            f"{k} " + " ".join(f"{c} {rec[k][c]:+.1%}" for c in cols) for k in ("STRAT", "EW", "MIX", "SPY")))
    if res.get("last_list"):
        ll = res["last_list"]
        out.append(f"   lista de la última señal ({ll['signal']}, {len(ll['names'])}): {' '.join(ll['names'])}")
    if res.get("bootstrap"):
        names = {"cagr_mom_ew": "CAGR STRAT−EW", "sharpe_mom_ew": "Sharpe STRAT−EW", "sharpe_mom_spy": "Sharpe STRAT−SPY", "calmar_mom_spy": "Calmar STRAT−SPY",
                 "sharpe_mix_spy": "Sharpe MIX−SPY", "calmar_mix_spy": "Calmar MIX−SPY"}
        out.append("   IC95 " + " · ".join(f"{names[k]} [{v['lo']:+.3f}; {v['hi']:+.3f}]"
                                          for k, v in res["bootstrap"].items()))
    return "\n".join(out)


def main() -> int:
    ap = argparse.ArgumentParser(description="Banco de pruebas estándar de hipótesis de compra")
    ap.add_argument("hipotesis")
    ap.add_argument("--costo", type=float, default=None, help="corrida única con ese costo por lado")
    ap.add_argument("--diagnostico", action="store_true", help="sin veredicto (p. ej. costo 0)")
    ap.add_argument("--reps", type=int, default=10_000)
    ap.add_argument("--actuales", action="store_true", help="agrega la corrida con integrantes actuales")
    ap.add_argument("--refresh", action="store_true")
    args = ap.parse_args()

    h = B.load_hypothesis(args.hipotesis)
    D = B.DATA
    m = D.Membership()
    keys = {D.price_key(t) for t in m.ever()} | {D.price_key(t) for t in D.PIT.CURRENT}
    close = D.download_close(keys, refresh=args.refresh)
    reused = [c for c in D.reused_tickers(close) if c != "SPY"]
    close = close.drop(columns=reused)

    bad = B.lookahead_check(close, h)
    if bad:
        print(f"⛔ Control de lookahead FALLA en {bad}: el puntaje usa datos posteriores a la fecha. No se corre.")
        return 2
    print(f"{h.name} ({h.version}) · archivo {h.path} sha256 {h.sha256[:12]} · commit {B.git_commit()} · "
          f"lookahead OK · {close.shape[1] - 1} papeles con precio")

    cache = {}

    def pit(d):
        if d not in cache:
            cache[d] = {D.price_key(t) for t in m.at(d)}
        return cache[d]

    current = {D.price_key(t) for t in D.PIT.CURRENT}
    if args.costo is not None:
        plan = [("SP500_PIT", pit, args.costo)]
    else:
        plan = [("SP500_PIT", pit, c) for c in B.COSTS]
        if args.actuales:
            plan.append(("SP500_CURRENT", lambda d: current, B.COSTS[0]))
    results = {}
    for label, fn, cost in plan:
        print(f"Corriendo {label} con costo {cost:.2%}...", flush=True)
        res = B.run(close, fn, h, cost_side=cost, reps=args.reps, label=label)
        results[(label, cost)] = res
        print(fmt(res), flush=True)

    signal_dates = sorted({r[0] for res in results.values() for r in res["_rebalances"]})
    bad = B.lookahead_check(close, h, dates=signal_dates)
    print(f"\nControl de lookahead sobre las {len(signal_dates)} fechas de señal: {'OK' if not bad else 'FALLA ' + str(bad[:5])}")
    verdict = None
    if bad:
        verdict = f"⛔ Sin veredicto: el puntaje usa datos futuros en {len(bad)} fechas de señal."
        print(verdict)
    elif not args.diagnostico and args.costo is None:
        verdict = B.decide(results[("SP500_PIT", B.COSTS[0])], results.get(("SP500_PIT", B.COSTS[1])), h.kind)
        cur = results.get(("SP500_CURRENT", B.COSTS[0]))
        if cur:
            d = cur["summary"]["full"]["MOM"]["cagr"] - results[("SP500_PIT", B.COSTS[0])]["summary"]["full"]["MOM"]["cagr"]
            print(f"\nSesgo de usar integrantes actuales: {d:+.1%} anual en STRAT")
        print("\n" + verdict)
    else:
        print("\n(diagnóstico: sin veredicto)")

    stamp = datetime.now().strftime("%Y%m%d-%H%M")
    dest = ROOT / "outputs" / "bench" / h.name / f"{stamp}-{B.git_commit()}"
    dest.mkdir(parents=True, exist_ok=True)
    dump = {"hypothesis": h.name, "version": h.version, "file": h.path, "sha256": h.sha256, "commit": B.git_commit(),
            "diagnostico": bool(args.diagnostico or args.costo is not None), "verdict": verdict,
            "excluidos_reutilizados": reused,
            "runs": {f"{k[0]}_{k[1]}": {kk: vv for kk, vv in v.items() if kk != "_rebalances"} for k, v in results.items()}}
    (dest / "resultado.json").write_text(json.dumps(dump, indent=1, default=str), encoding="utf-8")
    with (dest / "rebalanceos.csv").open("w", encoding="utf-8") as fh:
        fh.write("corrida,signal,nav,names\n")
        for (label, cost), res in results.items():
            for d, nav, names in res["_rebalances"]:
                fh.write(f"{label}_{cost},{d},{nav:.2f},{' '.join(names)}\n")
    print(f"→ {dest.relative_to(ROOT)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
