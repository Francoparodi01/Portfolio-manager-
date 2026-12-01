"""Congela la membresía histórica del S&P 500 (fja05680/sp500) en `lean/sp500_pit.py`.

    git clone --depth 1 https://github.com/fja05680/sp500 /tmp/fja
    python research/v5_momentum/build_sp500_pit.py /tmp/fja

Usa "S&P 500 Historical Components & Changes (Updated).csv": tickers tal como se llamaban en cada
fecha (FB hasta 2022, META después). Guarda el estado a la fecha base más los cambios posteriores, el
commit de origen y el hash del CSV, para que el universo quede fijado antes de correr (pre-registro).
"""
from __future__ import annotations

import csv
import hashlib
from pathlib import Path
import subprocess
import sys

BASE = "2015-01-01"
CSV_NAME = "S&P 500 Historical Components & Changes (Updated).csv"
OUT = Path(__file__).resolve().parent / "lean" / "sp500_pit.py"


def main(repo: str) -> int:
    path = Path(repo) / CSV_NAME
    raw = path.read_bytes()
    commit = subprocess.run(["git", "-C", repo, "log", "-1", "--format=%H %cs"], capture_output=True,
                            text=True).stdout.strip() or "desconocido"
    rows = [(r["date"], frozenset(t.strip() for t in r["tickers"].split(",") if t.strip()))
            for r in csv.DictReader(raw.decode("utf-8").splitlines())]
    rows.sort()
    base = [r for r in rows if r[0] <= BASE][-1]
    changes, prev = [], base[1]
    for d, members in rows:
        if d <= base[0]:
            continue
        add, rem = sorted(members - prev), sorted(prev - members)
        if add or rem:
            changes.append((d, tuple(add), tuple(rem)))
        prev = members
    lines = [
        '"""Membresía histórica del S&P 500, congelada (generado por build_sp500_pit.py; no editar)."""',
        f"SOURCE = 'fja05680/sp500 @ {commit} · {CSV_NAME}'",
        f"CSV_SHA256 = '{hashlib.sha256(raw).hexdigest()}'",
        f"LAST_DATE = '{rows[-1][0]}'",
        f"BASE_DATE = '{base[0]}'",
        f"BASE = {tuple(sorted(base[1]))!r}",
        "CHANGES = (",
        *[f"    ({d!r}, {a!r}, {r!r})," for d, a, r in changes],
        ")",
        f"CURRENT = {tuple(sorted(prev))!r}",
    ]
    OUT.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(f"{OUT.name}: base {base[0]} ({len(base[1])}), {len(changes)} cambios, último {rows[-1][0]} "
          f"({len(prev)} integrantes), {OUT.stat().st_size // 1024} KB")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1] if len(sys.argv) > 1 else "/tmp/fja"))
