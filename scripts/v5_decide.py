"""v5 · decisión pre-registrada a partir de los logs de LEAN (líneas V5SUMMARY).

    python scripts/v5_decide.py outputs/v5/lean/*.txt

Corrida principal: SP500_PIT, 0,75% por lado, deslistadas BASE.
C3: la conclusión (C1 y (C2 o C2b)) se sostiene con 1% por lado y con estrés −30% y −100%.
Decisión: falla C1 → se rechaza v5; pasa C1 pero no C2/C2b → BUY = SPY; pasa todo → papel prospectivo.
"""
from __future__ import annotations

import json
from pathlib import Path
import sys

PRIMARY = ("SP500_PIT", 0.0075, "BASE")
C3_RUNS = (("SP500_PIT", 0.01, "BASE"), ("SP500_PIT", 0.0075, -0.3), ("SP500_PIT", 0.0075, -1.0))


def load(paths) -> dict:
    runs = {}
    for p in paths:
        for line in Path(p).read_text(encoding="utf-8", errors="replace").splitlines():
            if "V5SUMMARY|" not in line:
                continue
            s = json.loads(line.split("V5SUMMARY|", 1)[1])
            st = s["delist_stress"]
            key = (s["universe"], round(float(s["cost_side"]), 4), st if st == "BASE" else round(float(st), 2))
            runs[key] = s | {"_file": str(p)}
    return runs


def _pct(x) -> str:
    return "—" if x is None else f"{x:+.1%}" if abs(x) < 10 else f"{x:+.0f}"


def _num(x) -> str:
    return "—" if x is None else f"{x:.2f}"


def table(runs: dict) -> None:
    for key, s in sorted(runs.items(), key=lambda kv: str(kv[0])):
        print(f"\n== {key[0]} · costo {key[1]:.2%} · deslistadas {key[2]} · {s['first']}→{s['last']} "
              f"· hist_lag {s.get('hist_lag')} · deslistadas en cartera {s.get('delisted_held')}")
        if s.get("pit_coverage"):
            cv = s["pit_coverage"]
            print(f"   cobertura fja→LEAN: mínima {cv['min']:.1%}, mediana {cv['median']:.1%} "
                  f"· sin match más frecuentes {[t for t, _ in s.get('pit_unmatched_top', [])[:12]]}")
        if s.get("fixed_without_data"):
            print(f"   sin datos en LEAN: {s['fixed_without_data'][:20]}")
        if "error" in s:
            print(f"   error: {s['error']}")
            continue
        for per in ("full", "p1", "p2"):
            p = s["summary"][per]
            print(f"   {per:4} {p['from']}→{p['to']}  " + "  ".join(
                f"{k} {_pct(p[k]['cagr'])} dd {_pct(p[k]['max_dd'])} sh {_num(p[k]['sharpe'])} ca {_num(p[k]['calmar'])}"
                for k in ("MOM", "EW", "MIX", "SPY") if k in p))
        c = s["criteria"]
        print(f"   C1 {'✅' if c['C1'] else '❌'} (exceso {_pct(c['excess_vs_ew'])}; p1 {_pct(c['excess_p1'])}, "
              f"p2 {_pct(c['excess_p2'])}) · C2 {'✅' if c['C2'] else '❌'} · C2b {'✅' if c['C2b'] else '❌'}")
        b = s.get("bootstrap")
        if b:
            print("   IC95 " + " · ".join(f"{k} [{v['lo']:+.3f}; {v['hi']:+.3f}] p>0 {v['p_pos']:.0%}"
                                         for k, v in b.items()))


def decide(runs: dict) -> str:
    p = runs.get(PRIMARY)
    if p is None or "criteria" not in p:
        return "Falta la corrida principal (SP500_PIT, 0,75%, BASE): sin decisión."
    c = p["criteria"]
    lines = []
    for name, base in (("C − B (sesgo de supervivientes)", ("SP500_CURRENT", 0.0075, "BASE")),
                       ("A − C (efecto del radar)", ("RADAR_FIXED", 0.0075, "BASE"))):
        a = runs.get(base)
        ref = runs.get(PRIMARY) if base[0] == "SP500_CURRENT" else runs.get(("SP500_CURRENT", 0.0075, "BASE"))
        if a and ref and "summary" in a and "summary" in ref:
            d = a["summary"]["full"]["MOM"]["cagr"] - ref["summary"]["full"]["MOM"]["cagr"]
            lines.append(f"{name}: {_pct(d)} anual en el CAGR de MOM")
    spy_pit = runs.get(("SPY_HOLDINGS_PIT", 0.0075, "BASE"))
    if spy_pit and "criteria" in spy_pit:
        same = spy_pit["criteria"]["C1"] == c["C1"]
        lines.append(f"Sensibilidad B' (holdings de SPY): C1 {'coincide' if same else 'NO coincide'} con B")
    weak = (p.get("bootstrap") or {}).get("cagr_mom_ew", {})
    if not c["C1"]:
        verdict = "❌ Falla C1 → se rechaza v5."
    elif not (c["C2"] or c["C2b"]):
        verdict = "🟡 Pasa C1, fallan C2 y C2b → la señal no paga su riesgo: BUY por defecto = SPY."
    else:
        missing = [r for r in C3_RUNS if r not in runs or "criteria" not in runs[r]]
        if missing:
            verdict = f"⏳ Pasan C1 y C2/C2b; falta C3: {missing}"
        else:
            holds = all(runs[r]["criteria"]["C1"] and (runs[r]["criteria"]["C2"] or runs[r]["criteria"]["C2b"])
                        for r in C3_RUNS)
            verdict = ("✅ Pasan C1, C2/C2b y C3 → v5 va a papel prospectivo (no a capital)." if holds
                       else "❌ Falla C3 (costos o deslistadas) → se rechaza v5.")
    if c["C1"] and weak and weak.get("lo", 0) <= 0:
        verdict += " Evidencia estadística débil (IC del exceso incluye 0)."
    return "\n".join(lines + [verdict])


def main(argv) -> int:
    if not argv:
        print(__doc__)
        return 2
    runs = load(argv)
    if not runs:
        print("no hay líneas V5SUMMARY")
        return 2
    table(runs)
    print("\n" + decide(runs))
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
