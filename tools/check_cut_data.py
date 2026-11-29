"""¿Hubo datos y plan en cada corte de /analisis_full (11, 13 y 16 ART)? Solo lectura.

Uso (cmd), por defecto hoy:
  docker exec -i cocos_scheduler python - < tools\\check_cut_data.py
  docker exec -i cocos_scheduler python - --desde 30/11/2026 --hasta 03/12/2026 < tools\\check_cut_data.py

Por corte muestra: cotizaciones en la hora previa, cuántas posiciones de la cartera tenían
cotización fresca (del mismo día, como las mide el replay), el snapshot de cartera usado y
el plan de producción guardado en los 45 minutos siguientes.
  OK            cotizaciones frescas y plan de producción
  SIN_DATOS     ninguna posición con cotización fresca: el corte no sirve para paridad
  SIN_PLAN      había datos pero producción no guardó plan
  PENDIENTE     el corte todavía no pasó
"""
import argparse
import asyncio
import os
import sys
from datetime import date, datetime, time, timedelta
from zoneinfo import ZoneInfo

import asyncpg

sys.path.insert(0, "/app")
from src.core.analysis_profile import ANALYSIS_FULL_HOURS_ART
from src.core.market_calendar import is_trading_day

ART = ZoneInfo("America/Argentina/Buenos_Aires")


def parse_day(text):
    return datetime.strptime(text, "%d/%m/%Y").date()


async def check_cut(conn, cut):
    quotes = await conn.fetchrow(
        """SELECT count(*) AS n, count(DISTINCT ticker) AS tickers, max(ts) AS last
           FROM market_prices WHERE ts > $1 AND ts <= $2 AND last_price > 0 AND currency = 'ARS'""",
        cut - timedelta(minutes=60), cut)
    snap = await conn.fetchrow(
        """SELECT s.snapshot_id, s.scraped_at,
                  COALESCE(array_agg(p.ticker) FILTER (WHERE p.quantity > 0), '{}') AS tickers
           FROM portfolio_snapshots s LEFT JOIN positions p ON p.snapshot_id = s.snapshot_id
           WHERE s.scraped_at <= $1
           GROUP BY s.snapshot_id, s.scraped_at ORDER BY s.scraped_at DESC LIMIT 1""", cut)
    held = list(snap["tickers"]) if snap else []
    day_start = datetime.combine(cut.astimezone(ART).date(), time(0), ART)
    fresh = await conn.fetchval(
        """SELECT count(DISTINCT ticker) FROM market_prices
           WHERE ticker = ANY($1) AND ts >= $2 AND ts <= $3 AND last_price > 0 AND currency = 'ARS'""",
        held, day_start, cut) if held else 0
    plan = await conn.fetchrow(
        """SELECT created_at, gate, feasible FROM execution_plans
           WHERE created_at >= $1 AND created_at <= $2 ORDER BY created_at LIMIT 1""",
        cut, cut + timedelta(minutes=45))
    if datetime.now(ART) < cut:
        status = "PENDIENTE"
    elif not fresh:
        status = "SIN_DATOS"
    elif plan is None:
        status = "SIN_PLAN"
    else:
        status = "OK"
    snap_age = (cut - snap["scraped_at"]).total_seconds() / 3600 if snap else None
    last = quotes["last"].astimezone(ART).strftime("%H:%M") if quotes["last"] else "--:--"
    return (f"{cut:%a %d/%m %H:%M}  {status:10} cotiz. 1h: {quotes['n']:5} ({quotes['tickers']:3} tickers, "
            f"última {last}) | cartera fresca {fresh}/{len(held)} | snapshot "
            f"{'-' if snap_age is None else f'{snap_age:4.1f} h'} | plan "
            + (f"{plan['created_at'].astimezone(ART):%H:%M} {plan['gate']} feasible={plan['feasible']}"
               if plan else "-")), status


async def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--desde")
    parser.add_argument("--hasta")
    args = parser.parse_args()
    today = datetime.now(ART).date()
    start = parse_day(args.desde) if args.desde else today
    end = parse_day(args.hasta) if args.hasta else start
    conn = await asyncpg.connect(os.environ["DATABASE_URL"].replace("postgresql+asyncpg://", "postgresql://"))
    counts = {}
    try:
        day = start
        while day <= end:
            if is_trading_day(day):
                for hour in ANALYSIS_FULL_HOURS_ART:
                    line, status = await check_cut(conn, datetime.combine(day, time(hour), ART))
                    counts[status] = counts.get(status, 0) + 1
                    print(line)
            else:
                print(f"{day:%a %d/%m}        sin rueda")
            day += timedelta(days=1)
    finally:
        await conn.close()
    print("Resumen:", ", ".join(f"{k} {v}" for k, v in sorted(counts.items())) or "sin cortes")


asyncio.run(main())
