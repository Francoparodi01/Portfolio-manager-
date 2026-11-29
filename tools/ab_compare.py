"""Compara dos corridas de /backtest fila por fila (operaciones, cartera diaria, decisiones).
Uso (cmd): docker exec -i cocos_telegram_bot python - <id_a> <id_b> < tools\\ab_compare.py
Sirve para el chequeo 'flags apagados = control': tiene que dar IDENTICAS."""
import csv, sys
from pathlib import Path

ROOT = Path("/app/outputs/backtests")
FILES = ("operaciones.csv", "cartera_diaria.csv", "decisiones.csv", "cortes.csv")
IGNORE = {"job_id", "run_id", "id", "created_at", "generated_at", "elapsed_ms", "duration_ms"}


def run_dir(prefix):
    found = [p for p in ROOT.iterdir() if p.name.startswith(prefix) and (p / "exports").is_dir()]
    if len(found) != 1:
        raise SystemExit(f"{prefix}: {len(found)} corridas con exports")
    return found[0]


def rows(path):
    if not path.exists():
        return None
    with path.open(encoding="utf-8") as f:
        return [{k: v for k, v in r.items() if k not in IGNORE} for r in csv.DictReader(f)]


a, b = run_dir(sys.argv[1]), run_dir(sys.argv[2])
print(f"A {a.name[:8]}  B {b.name[:8]}")
same = True
for name in FILES:
    ra, rb = rows(a / "exports" / name), rows(b / "exports" / name)
    if ra is None or rb is None:
        print(f"{name}: falta en {'A' if ra is None else 'B'}"); same = False; continue
    if ra == rb:
        print(f"{name}: {len(ra)} filas iguales"); continue
    same = False
    diff = next((i for i, (x, y) in enumerate(zip(ra, rb)) if x != y), min(len(ra), len(rb)))
    print(f"{name}: DISTINTAS ({len(ra)} vs {len(rb)} filas); primera diferencia en la fila {diff + 1}")
    if diff < min(len(ra), len(rb)):
        x, y = ra[diff], rb[diff]
        cols = [k for k in x if x.get(k) != y.get(k)][:6]
        for k in cols:
            print(f"   {k}: {x.get(k)!r} -> {y.get(k)!r}")
print("RESULTADO:", "IDENTICAS" if same else "DISTINTAS")
