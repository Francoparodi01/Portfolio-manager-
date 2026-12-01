"""Motor puro de la regla A (`momentum-a-v1`), sin dependencias.

Replica `src/analysis/momentum_shadow.py` (score, select_top y simulate) operación por operación,
para que Quantia y LEAN corran exactamente la misma lógica. El test
`tests/test_v5_engine_parity.py` exige 100% de coincidencia contra `momentum_shadow.simulate`.

Se pega sin cambios en el proyecto de QuantConnect. No toca precios: recibe diccionarios.
"""
from __future__ import annotations

import math

LOOKBACK, SKIP, HOLD = 252, 21, 21
TOP, MIN_NAMES, MIN_UNIVERSE = 0.10, 5, 20
COST_SIDE = 0.0075
WEIGHT_BAND = 0.25
NOT_LONGS = frozenset({
    "TQQQ", "SQQQ", "SPXL", "SPXS", "UPRO", "SPXU", "SOXL", "SOXS", "QLD", "QID", "SSO", "SDS", "SH", "PSQ",
    "TECL", "TECS", "VXX", "UVXY", "SVXY", "VIXY", "TNA", "TZA", "FAS", "FAZ", "NUGT", "DUST", "LABU", "LABD",
    "TMF", "TBT", "SPY", "QQQ",
})


def _ok(x) -> bool:
    return x is not None and not (isinstance(x, float) and math.isnan(x))


def momentum_score(c_t, c_skip, c_lookback):
    """Retorno de t−252 a t−21; None si falta alguno de los tres cierres (igual que el shift de pandas)."""
    if not (_ok(c_t) and _ok(c_skip) and _ok(c_lookback)) or c_lookback == 0:
        return None
    return c_skip / c_lookback - 1


def select_top(scores: dict) -> list:
    """Top 10% (mínimo 5) si hay al menos 20 papeles con puntaje. Desempate determinístico por clave."""
    s = [(k, v) for k, v in scores.items() if _ok(v)]
    if len(s) < MIN_UNIVERSE:
        return []
    k = max(MIN_NAMES, int(math.ceil(TOP * len(s))))
    s.sort(key=lambda kv: (-kv[1], str(kv[0])))
    return [kv[0] for kv in s[:k]]


class Book:
    """Cartera contable: efectivo, cantidades, costos sobre el notional operado y banda de 25%."""

    def __init__(self, capital: float, cost_side: float = COST_SIDE, band: float = WEIGHT_BAND):
        self.cash = float(capital)
        self.qty: dict = {}
        self.cost_side = cost_side
        self.band = band
        self.traded = 0.0
        self.trades = 0
        self.pending = None          # lista de (clave, peso) o None; peso None = igual peso

    def equity(self, px: dict) -> float:
        return self.cash + sum(q * px[s] for s, q in self.qty.items() if _ok(px.get(s)))

    def haircut(self, key, change: float) -> None:
        """Estrés de deslistamiento: la posición pierde `change` (−0,30 o −1,00)."""
        if key in self.qty:
            self.qty[key] *= (1 + change)
            if self.qty[key] <= 0:
                self.qty.pop(key)

    def liquidate(self, key, price) -> None:
        """Deslistamiento (ciclo de vida de LEAN): se vende todo al último precio, con costo."""
        if key in self.qty and _ok(price):
            val = self.qty.pop(key) * price
            self.cash += val * (1 - self.cost_side)
            self._log(val)

    def rebalance(self, targets, px: dict) -> None:
        """`targets`: lista ordenada de (clave, peso). Peso None en todas = igual peso entre los que tienen precio.

        Mismo orden que `momentum_shadow.simulate`: ventas de los que salen, recortes, compras limitadas
        por el efectivo. Los que siguen solo se ajustan si se desvían más que la banda.
        """
        c = self.cost_side
        valid = [(s, w) for s, w in targets if _ok(px.get(s))]
        equity = self.equity(px)
        n = len(valid)
        tgt = {s: (equity / n if w is None else equity * w) for s, w in valid} if n else {}
        keys = [s for s, _ in valid]
        for s in list(self.qty):
            if s not in tgt and _ok(px.get(s)):
                val = self.qty.pop(s) * px[s]
                self.cash += val * (1 - c)
                self._log(val)
        for s in keys:
            target, cur = tgt[s], self.qty.get(s, 0.0) * px[s]
            if s in self.qty and target and abs(target - cur) / target <= self.band:
                continue
            if cur > target:
                self.qty[s] -= (cur - target) / px[s]
                self.cash += (cur - target) * (1 - c)
                self._log(cur - target)
        for s in keys:
            target, cur = tgt[s], self.qty.get(s, 0.0) * px[s]
            if s in self.qty and target and abs(target - cur) / target <= self.band:
                continue
            diff = min(target - cur, self.cash / (1 + c))
            if diff > 1e-6:
                self.qty[s] = self.qty.get(s, 0.0) + diff / px[s]
                self.cash -= diff * (1 + c)
                self._log(diff)

    def _log(self, value: float) -> None:
        self.traded += value
        self.trades += 1


class Runner:
    """Una rueda por llamada, en el orden de `simulate`: ejecutar lo pendiente → NAV → señal.

    Calendario: señal en la primera rueda y cada 21 ruedas desde la última señal con lista; si no hay
    lista (universo < 20), reintenta al día siguiente. Todas las carteras comparten las fechas.
    """

    def __init__(self, books: dict):
        self.books = books
        self.i = -1
        self.last_signal = None

    def step(self, px: dict, signal_fn) -> dict:
        """`px`: precio con ffill por clave. `signal_fn()` -> {nombre_cartera: targets} o {} si no hay lista."""
        self.i += 1
        for book in self.books.values():
            if book.pending is not None and self.i > 0:
                book.rebalance(book.pending, px)
                book.pending = None
        navs = {name: book.equity(px) for name, book in self.books.items()}
        if self.last_signal is None or self.i - self.last_signal >= HOLD:
            plan = signal_fn()
            if plan:
                for name, targets in plan.items():
                    if name in self.books:
                        self.books[name].pending = targets
                self.last_signal = self.i
        return navs
