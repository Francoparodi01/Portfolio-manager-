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
        self.deferred = 0            # operaciones postergadas por falta de precio del día (modo estricto)
        self.carry: set = set()      # ventas pendientes de papeles que salieron sin precio del día
        self.pending = None          # lista de (clave, peso[, banda]) o None; peso None = igual peso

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
        self.carry.discard(key)
        if key in self.qty and _ok(price):
            val = self.qty.pop(key) * price
            self.cash += val * (1 - self.cost_side)
            self._log(val)

    def _sell_all(self, s, price) -> None:
        val = self.qty.pop(s) * price
        self.cash += val * (1 - self.cost_side)
        self._log(val)

    def flush_carry(self, px: dict, fresh) -> None:
        """Modo estricto: vende los papeles que salieron de la lista apenas tienen precio del día."""
        for s in list(self.carry):
            if s not in self.qty:
                self.carry.discard(s)
            elif s in fresh and _ok(px.get(s)):
                self._sell_all(s, px[s])
                self.carry.discard(s)

    def rebalance(self, targets, px: dict, fresh=None) -> None:
        """`targets`: lista ordenada de (clave, peso) o (clave, peso, banda). Peso None = igual peso entre
        los que tienen precio; banda None = la del libro.

        Mismo orden que `momentum_shadow.simulate`: ventas de los que salen, recortes, compras limitadas
        por el efectivo. Los que siguen solo se ajustan si se desvían más que la banda.

        `fresh=None` replica Quantia (opera con el último precio aunque sea viejo). Con `fresh` (conjunto de
        claves con cierre del día), nada se opera a precio viejo: las ventas de los que salen se postergan
        hasta que haya precio y las compras/recortes de esa clave se saltean (el efectivo queda).
        """
        c = self.cost_side
        valid = [(t[0], t[1], t[2] if len(t) > 2 else None) for t in targets if _ok(px.get(t[0]))]
        equity = self.equity(px)
        n = len(valid)
        tgt = {s: (equity / n if w is None else equity * w) for s, w, _ in valid} if n else {}
        band = {s: (self.band if b is None else b) for s, _, b in valid}
        keys = [s for s, _, _ in valid]
        self.carry -= set(tgt)

        def tradable(s) -> bool:
            if fresh is None or s in fresh:
                return True
            self.deferred += 1
            return False

        for s in list(self.qty):
            if s not in tgt and _ok(px.get(s)):
                if tradable(s):
                    self._sell_all(s, px[s])
                else:
                    self.carry.add(s)
        for s in keys:
            target, cur = tgt[s], self.qty.get(s, 0.0) * px[s]
            if s in self.qty and target and abs(target - cur) / target <= band[s]:
                continue
            if cur > target and tradable(s):
                self.qty[s] -= (cur - target) / px[s]
                self.cash += (cur - target) * (1 - c)
                self._log(cur - target)
        for s in keys:
            target, cur = tgt[s], self.qty.get(s, 0.0) * px[s]
            if s in self.qty and target and abs(target - cur) / target <= band[s]:
                continue
            diff = min(target - cur, self.cash / (1 + c))
            if diff > 1e-6 and tradable(s):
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

    def __init__(self, books: dict, hold: int = HOLD):
        self.books = books
        self.hold = hold
        self.i = -1
        self.last_signal = None

    def step(self, px: dict, signal_fn, fresh=None) -> dict:
        """`px`: precio con ffill por clave. `signal_fn()` -> {nombre_cartera: targets} o {} si no hay lista.
        `fresh`: claves con cierre del día (modo estricto); None = como Quantia."""
        self.i += 1
        for book in self.books.values():
            if fresh is not None:
                book.flush_carry(px, fresh)
            if book.pending is not None and self.i > 0:
                book.rebalance(book.pending, px, fresh)
                book.pending = None
        navs = {name: book.equity(px) for name, book in self.books.items()}
        if self.last_signal is None or self.i - self.last_signal >= self.hold:
            plan = signal_fn()
            if plan:
                for name, targets in plan.items():
                    if name in self.books:
                        self.books[name].pending = targets
                self.last_signal = self.i
        return navs
