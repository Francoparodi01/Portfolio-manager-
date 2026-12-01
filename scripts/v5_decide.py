"""v5 · decisión pre-registrada a partir de los logs de LEAN (líneas V5SUMMARY).

    python scripts/v5_decide.py outputs/v5/lean/*.txt
    python scripts/v5_decide.py outputs/v5/lean/*.txt --quantia outputs/v5/quantia_radar/rebalanceos.csv

Cada corrida se identifica por (universo, costo, deslistadas, inicio, fin): el smoke no pisa a la principal.
Solo cuentan para decidir las corridas con la ventana completa (2017-01-03 → 2026-11-30).

Compuertas (si alguna falla, no hay veredicto):
- P0: el radar fijo en LEAN coincide con Quantia (v5_compare_p0: Jaccard mediana ≥ 0,90, mismas fechas).
- Historia sin desfase (hist_lag = 0) en las corridas que deciden.
- Cobertura de la membresía S&P 500 en LEAN: mediana ≥ 98% y mínima ≥ 95%.

Criterios: C1 sobre la principal (SP500_PIT, 0,75%, BASE). La variante candidata es MOM si pasa C2, si no
MIX si pasa C2b. C3: ESA MISMA variante tiene que pasar C1 y su criterio de riesgo con 1% por lado y con
estrés −30% y −100% en deslistadas.
"""
from __future__ import annotations

import argparse
import importlib.util
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
WINDOW = ("2017-01-03", "2026-11-30")
PRIMARY = ("SP500_PIT", 0.0075, "BASE")
RADAR = ("RADAR_FIXED", 0.0075, "BASE")
C3_RUNS = (("SP500_PIT", 0.01, "BASE"), ("SP500_PIT", 0.0075, -0.3), ("SP500_PIT", 0.0075, -1.0))
COVERAGE_MEDIAN, COVERAGE_MIN = 0.98, 0.95


def _compare_module():
    spec = importlib.util.spec_from_file_location("v5_compare_p0_d", ROOT / "scripts" / "v5_compare_p0.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def run_key(s: dict) -> tuple:
    st = s["delist_stress"]
    return (s["universe"], round(float(s["cost_side"]), 4), st if st == "BASE" else round(float(st), 2),
            s.get("start") or s.get("first"), s.get("end") or s.get("last"))


def load(paths) -> dict:
    runs = {}
    for p in paths:
        for line in Path(p).read_text(encoding="utf-8", errors="replace").splitlines():
            if "V5SUMMARY|" not in line:
                continue
            s = json.loads(line.split("V5SUMMARY|", 1)[1])
            runs[run_key(s)] = s | {"_file": str(p)}
    return runs


def full(runs: dict, key3: tuple):
    """La corrida con esa configuración y la ventana completa, o None."""
    return runs.get(key3 + WINDOW)


def _pct(x) -> str:
    return "—" if x is None else f"{x:+.1%}" if abs(x) < 10 else f"{x:+.0f}"


def _num(x) -> str:
    return "—" if x is None else f"{x:.2f}"


def table(runs: dict) -> None:
    for key, s in sorted(runs.items(), key=lambda kv: str(kv[0])):
        tag = "" if key[3:] == WINDOW else "  [ventana parcial: no decide]"
        print(f"\n== {key[0]} · costo {key[1]:.2%} · deslistadas {key[2]} · {key[3]}→{key[4]}{tag}"
              f"\n   hist_lag {s.get('hist_lag')} · deslistadas en cartera {s.get('delisted_held')} "
              f"· postergadas sin precio {s.get('deferred')}")
        if s.get("pit_coverage"):
            cv = s["pit_coverage"]
            print(f"   cobertura fja→LEAN: mínima {cv['min']:.1%}, mediana {cv['median']:.1%} "
                  f"· sin match más frecuentes {[t for t, _ in s.get('pit_unmatched_top', [])[:12]]}")
        if s.get("fixed_without_data"):
            print(f"   sin datos en LEAN: {s['fixed_without_data'][:20]}")
        if "error" in s or "summary" not in s:
            print(f"   error: {s.get('error')}")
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


def gates(runs: dict, quantia_csv: Path | None) -> list[str]:
    """Compuertas que fallan o faltan (vacía = se puede decidir)."""
    fails = []
    radar = full(runs, RADAR)
    if radar is None:
        fails.append("P0: falta la corrida radar_base con ventana completa")
    elif quantia_csv is None or not quantia_csv.exists():
        fails.append("P0: falta outputs/v5/quantia_radar/rebalanceos.csv (scripts/v5_quantia_radar.py)")
    else:
        C = _compare_module()
        r = C.compare(C.parse_lean(Path(radar["_file"])), C.parse_quantia(quantia_csv))
        ok = (r["median_jaccard"] is not None and r["median_jaccard"] >= C.THRESHOLD
              and not r["only_lean"] and not r["only_quantia"])
        if not ok:
            fails.append(f"P0: no pasa (Jaccard mediana {r['median_jaccard']}, fechas distintas "
                         f"{len(r['only_lean']) + len(r['only_quantia'])})")
    for key3 in (PRIMARY,) + C3_RUNS:
        s = full(runs, key3)
        if s is None:
            continue
        if s.get("hist_lag", 1) != 0:
            fails.append(f"{key3}: historia desfasada en {s.get('hist_lag')} señales")
        cv = s.get("pit_coverage")
        if not cv or cv["median"] < COVERAGE_MEDIAN or cv["min"] < COVERAGE_MIN:
            fails.append(f"{key3}: cobertura insuficiente {cv}")
    return fails


def decide(runs: dict, quantia_csv: Path | None = None) -> str:
    p = full(runs, PRIMARY)
    if p is None or "criteria" not in p:
        return "Falta la corrida principal (SP500_PIT, 0,75%, BASE, ventana completa): sin decisión."
    lines = []
    cur, radar = full(runs, ("SP500_CURRENT", 0.0075, "BASE")), full(runs, RADAR)
    if cur and "summary" in cur:
        lines.append("C − B (sesgo de supervivientes): "
                     f"{_pct(cur['summary']['full']['MOM']['cagr'] - p['summary']['full']['MOM']['cagr'])} anual")
        if radar and "summary" in radar:
            lines.append("A − C (efecto del radar): "
                         f"{_pct(radar['summary']['full']['MOM']['cagr'] - cur['summary']['full']['MOM']['cagr'])} anual")
    b2 = full(runs, ("SPY_HOLDINGS_PIT", 0.0075, "BASE"))
    if b2 and "criteria" in b2:
        same = b2["criteria"]["C1"] == p["criteria"]["C1"]
        lines.append(f"Sensibilidad B' (holdings de SPY): C1 {'coincide' if same else 'NO coincide'} con B")

    fails = gates(runs, quantia_csv)
    if fails:
        return "\n".join(lines + ["⛔ Sin veredicto: fallan o faltan compuertas:"] + [f"   - {f}" for f in fails])

    c = p["criteria"]
    if not c["C1"]:
        verdict = "❌ Falla C1 → se rechaza v5."
    elif not (c["C2"] or c["C2b"]):
        verdict = "🟡 Pasa C1, fallan C2 y C2b → la señal no paga su riesgo: BUY por defecto = SPY."
    else:
        variant, risk = ("MOM", "C2") if c["C2"] else ("MIX", "C2b")
        missing = [r for r in C3_RUNS if full(runs, r) is None or "criteria" not in full(runs, r)]
        if missing:
            verdict = f"⏳ Pasan C1 y {risk} ({variant}); falta C3: {missing}"
        else:
            holds = all(full(runs, r)["criteria"]["C1"] and full(runs, r)["criteria"][risk] for r in C3_RUNS)
            verdict = (f"✅ {variant} pasa C1, {risk} y C3 → v5 ({variant}) va a papel prospectivo (no a capital)."
                       if holds else f"❌ {variant} no sostiene C1 y {risk} en C3 (costos o deslistadas) → se rechaza v5.")
    weak = (p.get("bootstrap") or {}).get("cagr_mom_ew", {})
    if c["C1"] and weak and weak.get("lo", 0) <= 0:
        verdict += " Evidencia estadística débil (IC del exceso incluye 0)."
    return "\n".join(lines + [verdict])


def main(argv) -> int:
    ap = argparse.ArgumentParser(description="v5: tabla de corridas y decisión pre-registrada")
    ap.add_argument("logs", nargs="+")
    ap.add_argument("--quantia", default=str(ROOT / "outputs" / "v5" / "quantia_radar" / "rebalanceos.csv"))
    args = ap.parse_args(argv)
    runs = load(args.logs)
    if not runs:
        print("no hay líneas V5SUMMARY")
        return 2
    table(runs)
    print("\n" + decide(runs, Path(args.quantia)))
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
