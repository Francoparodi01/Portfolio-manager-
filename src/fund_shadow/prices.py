"""Proveedores de precios USD y caché PIT (el primer valor visto gana)."""
from __future__ import annotations

import csv
import json
import logging
from datetime import date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Protocol

from .models import NY, AssetInfo, Bar, CorporateAction, D, bar_is_final, iso

log = logging.getLogger(__name__)


class PriceProvider(Protocol):
    name: str

    def bars(self, symbol: str, start: date, end: date) -> list[Bar]: ...

    def actions(self, symbol: str, start: date, end: date) -> list[CorporateAction]: ...

    def last_price(self, symbol: str) -> tuple[Decimal, datetime] | None: ...

    def asset_info(self, symbol: str) -> AssetInfo | None: ...


class StaticPriceProvider:
    """Proveedor en memoria (tests y demo)."""

    name = "static"

    def __init__(self, bars: dict[str, list[Bar]] | None = None,
                 actions: dict[str, list[CorporateAction]] | None = None,
                 info: dict[str, AssetInfo] | None = None,
                 last: dict[str, tuple[Decimal, datetime]] | None = None):
        self._bars = bars or {}
        self._actions = actions or {}
        self._info = info or {}
        self._last = last or {}

    def bars(self, symbol, start, end):
        return [b for b in self._bars.get(symbol, []) if start <= b.session_date <= end]

    def actions(self, symbol, start, end):
        return [a for a in self._actions.get(symbol, []) if start <= a.ex_date <= end]

    def last_price(self, symbol):
        return self._last.get(symbol)

    def asset_info(self, symbol):
        return self._info.get(symbol)

    def set_last(self, symbol: str, price, ts: datetime):
        self._last[symbol] = (D(price), ts)


class CsvPriceProvider(StaticPriceProvider):
    """Carpeta con {SYMBOL}.csv (date,open,high,low,close,volume[,dividend,split]) e info.json."""

    name = "csv"

    def __init__(self, folder: str | Path):
        folder = Path(folder)
        bars: dict[str, list[Bar]] = {}
        actions: dict[str, list[CorporateAction]] = {}
        for f in sorted(folder.glob("*.csv")):
            sym = f.stem.upper()
            with f.open(encoding="utf-8-sig", newline="") as fh:
                for row in csv.DictReader(fh):
                    d = date.fromisoformat(row["date"])
                    bars.setdefault(sym, []).append(Bar(sym, d, D(row["open"]), D(row["high"]), D(row["low"]),
                                                        D(row["close"]), D(row.get("volume") or 0)))
                    if row.get("dividend") and D(row["dividend"]) > 0:
                        actions.setdefault(sym, []).append(CorporateAction(sym, d, "DIVIDEND", D(row["dividend"])))
                    if row.get("split") and D(row["split"]) not in (0, 1):
                        actions.setdefault(sym, []).append(CorporateAction(sym, d, "SPLIT", D(row["split"])))
        info = {}
        info_path = folder / "info.json"
        if info_path.exists():
            for sym, v in json.loads(info_path.read_text(encoding="utf-8")).items():
                info[sym.upper()] = AssetInfo(sym.upper(), v["quote_type"], v.get("name", ""))
        super().__init__(bars, actions, info)


class YFinanceProvider:
    """Precios USD vía yfinance (regla del repo: performance en USD vía yfinance).

    OHLC sin ajuste por dividendos (auto_adjust=False). Yahoo ajusta por splits la
    historia; por eso la caché guarda el primer valor visto y los splits se aplican
    como evento sobre las posiciones en su ex-date.
    """

    name = "yfinance"

    def __init__(self):
        import yfinance  # noqa: F401  (falla temprano si no está instalado)

    def _ticker(self, symbol: str):
        import yfinance as yf
        return yf.Ticker(symbol)

    def _history(self, symbol, start, end):
        return self._ticker(symbol).history(start=start.isoformat(), end=(end + timedelta(days=1)).isoformat(),
                                            interval="1d", auto_adjust=False, actions=True)

    def bars(self, symbol, start, end):
        df = self._history(symbol, start, end)
        out = []
        for idx, row in df.iterrows():
            d = idx.date()
            if any(row[c] != row[c] for c in ("Open", "High", "Low", "Close")):  # NaN
                continue
            out.append(Bar(symbol, d, D(float(row["Open"])), D(float(row["High"])), D(float(row["Low"])),
                           D(float(row["Close"])), D(float(row.get("Volume", 0) or 0))))
        return out

    def actions(self, symbol, start, end):
        df = self._history(symbol, start, end)
        out = []
        for idx, row in df.iterrows():
            d = idx.date()
            div = float(row.get("Dividends", 0) or 0)
            spl = float(row.get("Stock Splits", 0) or 0)
            if div > 0:
                out.append(CorporateAction(symbol, d, "DIVIDEND", D(div)))
            if spl not in (0.0, 1.0):
                out.append(CorporateAction(symbol, d, "SPLIT", D(spl)))
        return out

    def last_price(self, symbol):
        t = self._ticker(symbol)
        try:
            p = t.fast_info["last_price"]
            if p and p == p:
                return D(float(p)), datetime.now(NY)
        except Exception as exc:  # pragma: no cover - depende de red
            log.warning("fast_info falló para %s: %s", symbol, type(exc).__name__)
        df = t.history(period="1d", interval="1m")
        if len(df):
            return D(float(df["Close"].iloc[-1])), df.index[-1].to_pydatetime()
        return None

    def asset_info(self, symbol):
        info = self._ticker(symbol).info or {}
        qt = (info.get("quoteType") or "").upper()
        if not qt:
            return None
        return AssetInfo(symbol, qt, info.get("longName") or info.get("shortName") or "")


def bar_problem(b: Bar) -> str | None:
    """Vela imposible: se descarta y se informa (un precio 0 o invertido rompe fills y NAV)."""
    if min(b.open, b.high, b.low, b.close) <= 0:
        return "PRECIO_NO_POSITIVO"
    if b.high < b.low:
        return "MAXIMO_MENOR_QUE_MINIMO"
    tol = b.high * Decimal("0.001")
    if not (b.low - tol <= b.open <= b.high + tol and b.low - tol <= b.close <= b.high + tol):
        return "APERTURA_O_CIERRE_FUERA_DE_RANGO"
    return None


def sync_prices(store, provider: PriceProvider, symbols: list[str], start: date, end: date,
                now: datetime) -> dict:
    """Trae velas y eventos; guarda sólo velas finales (cierre + 30'). Primer valor visto gana."""
    report = {"bars_new": 0, "actions_new": 0, "errors": {}, "invalid_bars": {}}
    fetched_at = iso(now)
    for sym in sorted(set(symbols)):
        try:
            last = store.last_bar_date(sym)
            s = max(start, last - timedelta(days=7)) if last else start
            bars = []
            for b in provider.bars(sym, s, end):
                if not bar_is_final(b.session_date, now):
                    continue
                prob = bar_problem(b)
                if prob:
                    report["invalid_bars"].setdefault(sym, []).append(f"{b.session_date}:{prob}")
                    continue
                bars.append(b)
            acts = provider.actions(sym, s, end)
            store.begin()
            try:
                report["bars_new"] += store.insert_bars(bars, provider.name, fetched_at)
                report["actions_new"] += store.insert_actions(acts, provider.name, fetched_at)
                if store.asset_info(sym) is None:
                    info = provider.asset_info(sym)
                    if info:
                        store.x("INSERT OR IGNORE INTO asset_info VALUES (?,?,?,?)",
                                (sym, info.quote_type, info.name, fetched_at))
                store.commit()
            except Exception:
                store.rollback()
                raise
        except Exception as exc:
            report["errors"][sym] = f"{type(exc).__name__}: {exc}"[:300]
            log.warning("sync_prices %s: %s", sym, exc)
    return report
