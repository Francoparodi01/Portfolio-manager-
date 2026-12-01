"""v5 · P0 fase 2 (paridad de datos): compara las listas de LEAN (radar fijo) con las de Quantia.

    python scripts/v5_compare_p0.py outputs/v5/lean/radar_base.txt
    python scripts/v5_compare_p0.py LOG_LEAN --quantia outputs/v5/quantia_radar/rebalanceos.csv

Criterio pre-registrado: mediana de coincidencia (Jaccard) ≥ 0,90 y ninguna divergencia sistemática de código.
Si no se cumple, se diagnostica la primera divergencia; nunca se ajusta la estrategia para que coincida.
"""
from __future__ import annotations

import argparse
import csv
import re
import statistics
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
REB = re.compile(r"V5REB\|(\d{4}-\d{2}-\d{2})\|([0-9.]+)\|(.*)$")
THRESHOLD = 0.90


def parse_lean(path: Path) -> dict:
    out = {}
    for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
        m = REB.search(line.strip())
        if m:
            out[m.group(1)] = (float(m.group(2)), m.group(3).split())
    return out


def parse_quantia(path: Path) -> dict:
    with path.open(encoding="utf-8") as fh:
        return {r["signal"]: (float(r["nav_mom"]), r["names"].split()) for r in csv.DictReader(fh)}


def compare(lean: dict, quantia: dict) -> dict:
    common = sorted(set(lean) & set(quantia))
    rows, first = [], None
    for d in common:
        a, b = set(lean[d][1]), set(quantia[d][1])
        j = len(a & b) / len(a | b) if a | b else 1.0
        rows.append((d, j, sorted(a - b), sorted(b - a)))
        if first is None and j < 1:
            first = rows[-1]
    rets = []
    for d0, d1 in zip(common, common[1:]):
        rl = lean[d1][0] / lean[d0][0] - 1
        rq = quantia[d1][0] / quantia[d0][0] - 1
        rets.append(rl - rq)
    js = [r[1] for r in rows]
    return dict(common=len(common), only_lean=sorted(set(lean) - set(quantia)),
                only_quantia=sorted(set(quantia) - set(lean)),
                median_jaccard=statistics.median(js) if js else None,
                identical=sum(1 for j in js if j == 1) / len(js) if js else None,
                worst=sorted(rows, key=lambda r: r[1])[:5], first=first,
                period_ret_diff_mean=statistics.mean(rets) if rets else None,
                period_ret_diff_abs=statistics.mean(abs(x) for x in rets) if rets else None)


def main() -> int:
    ap = argparse.ArgumentParser(description="v5 P0: LEAN vs Quantia sobre el radar fijo")
    ap.add_argument("lean_log")
    ap.add_argument("--quantia", default=str(ROOT / "outputs" / "v5" / "quantia_radar" / "rebalanceos.csv"))
    args = ap.parse_args()
    lean, quantia = parse_lean(Path(args.lean_log)), parse_quantia(Path(args.quantia))
    if not lean:
        print("no hay líneas V5REB en el log de LEAN")
        return 2
    r = compare(lean, quantia)
    print(f"Rebalanceos: LEAN {len(lean)} · Quantia {len(quantia)} · en común {r['common']}")
    if r["only_lean"] or r["only_quantia"]:
        print(f"  ⚠️ fechas distintas: solo LEAN {r['only_lean'][:5]} · solo Quantia {r['only_quantia'][:5]} "
              "(calendario o universo < 20: primera divergencia a revisar)")
    if r["median_jaccard"] is None:
        return 2
    print(f"Jaccard mediana {r['median_jaccard']:.3f} · listas idénticas {r['identical']:.0%}")
    print(f"Retorno por período LEAN − Quantia: medio {r['period_ret_diff_mean']:+.2%} · "
          f"absoluto medio {r['period_ret_diff_abs']:.2%}")
    if r["first"]:
        d, j, a, b = r["first"]
        print(f"Primera divergencia {d} (J={j:.2f}): solo LEAN {a} · solo Quantia {b}")
    for d, j, a, b in r["worst"]:
        if j < 1:
            print(f"  {d} J={j:.2f} solo LEAN {a[:8]} · solo Quantia {b[:8]}")
    ok = r["median_jaccard"] >= THRESHOLD and not r["only_lean"] and not r["only_quantia"]
    print("P0 datos: ✅ PASA" if ok else "P0 datos: ❌ NO PASA → diagnosticar la primera divergencia "
          "(calendario → universo → precios → lookback → ranking → selección → pesos)")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
