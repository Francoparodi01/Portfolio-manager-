"""Genera el gráfico RRG y la lectura de rotación sectorial.

Uso:
    python scripts/run_sector_rotation.py                    # semanal, datos de yfinance
    python scripts/run_sector_rotation.py --sector XLK       # fuerza el bloque de líderes de XLK
    python scripts/run_sector_rotation.py --hasta 15/10/2026 # el cuadro como estaba a esa fecha (ventana por defecto)
    python scripts/run_sector_rotation.py --desde 01/09/2026 --hasta 27/11/2026
                                                             # fuerza relativa medida en ese rango
                                                             # (diario hasta ~6 meses, semanal si es más largo)
    python scripts/run_sector_rotation.py --sin-historico    # más rápido, sin estadística por cuadrante
    python scripts/run_sector_rotation.py --precios precios.csv   # offline: CSV diario (fecha + una columna por ticker)

Salida (en --out, por defecto output/sector-rotation/):
    rotacion_YYYYMMDD.png, rotacion_YYYYMMDD.txt (texto completo),
    rotacion_YYYYMMDD_caption.txt y rotacion_YYYYMMDD_detalle.txt (los usa /rotacion en Telegram)
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from src.analysis.sector_rotation import load_config, parse_date, run_rotation  # noqa: E402


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--config", default=None)
    ap.add_argument("--sector", default=None, help="Sector para el bloque de líderes (ej. XLK)")
    ap.add_argument("--sin-historico", action="store_true")
    ap.add_argument("--sin-lideres", action="store_true")
    ap.add_argument("--precios", default=None, help="CSV de cierres diarios para correr sin red")
    ap.add_argument("--out", default=str(ROOT / "output" / "sector-rotation"))
    ap.add_argument("--quiet", action="store_true", help="Solo imprime la ruta del PNG")
    ap.add_argument("--desde", default=None, help="Inicio de la ventana de medición (DD/MM/AAAA)")
    ap.add_argument("--hasta", default=None, help="Fecha de corte (DD/MM/AAAA); por defecto, último cierre")
    args = ap.parse_args()

    kwargs = {}
    if args.precios:
        prices = pd.read_csv(args.precios, index_col=0, parse_dates=True).sort_index()
        kwargs["fetch"] = lambda tickers, _period: prices[[t for t in tickers if t in prices.columns]]
    try:
        desde = parse_date(args.desde) if args.desde else None
        hasta = parse_date(args.hasta) if args.hasta else None
        if desde and hasta and desde >= hasta:
            raise ValueError("'desde' tiene que ser anterior a 'hasta'.")
        cfg = load_config(args.config)
        if args.sector and args.sector.upper() not in cfg.sectors:
            raise ValueError(f"Sector desconocido: {args.sector.upper()}. Opciones: {', '.join(cfg.sectors)}.")
        report = run_rotation(
            cfg,
            with_leaders=not args.sin_lideres,
            with_stats=not args.sin_historico,
            focus_sector=args.sector.upper() if args.sector else None,
            desde=desde,
            hasta=hasta,
            **kwargs,
        )
    except ValueError as exc:  # error de uso: mensaje corto, sin traceback
        print(str(exc), file=sys.stderr)
        return 2
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    stem = f"rotacion_{report.as_of:%Y%m%d}"
    (out / f"{stem}.png").write_bytes(report.png)
    text = f"{report.caption}\n\n{report.detail}"
    (out / f"{stem}.txt").write_text(text, encoding="utf-8")
    (out / f"{stem}_caption.txt").write_text(report.caption, encoding="utf-8")
    (out / f"{stem}_detalle.txt").write_text(report.detail, encoding="utf-8")
    if args.quiet:
        print(out / f"{stem}.png")
    else:
        print(text)
        print(f"\nGuardado en {out / stem}.png / .txt")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
