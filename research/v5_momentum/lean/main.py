# region imports
from AlgorithmImports import *
# endregion
"""v5 · P0/P1/P2 en QuantConnect (LEAN). Pre-registro: claude/v5-momentum-preregistro-2026-12-01.md

No opera: LEAN solo aporta precios, universo y deslistamientos. Nada se opera a precio viejo: una
clave sin cierre del día no se compra ni se recorta, y si sale de la lista se vende con el próximo cierre. Las carteras se llevan con el motor puro
`engine.py` (el mismo que replica `momentum_shadow.simulate` al 100%), así no hay diferencias de fills.

Carteras en la misma corrida y en las mismas fechas:
- MOM: regla A (top 10% por retorno t−252→t−21, igual peso, cada 21 ruedas, banda 25%, cierre t+1).
- MIX: SPY vuelve exacto a 50% en cada rebalanceo; la otra mitad es la lista de MOM (0,5/k, banda 25%).
- EW:  igual peso de todo el universo elegible del día (contrafáctico de C1).
- SPY: comprado y mantenido, sin costo (referencia de C2).

Parámetros (pestaña Parameters del proyecto):
- universe: RADAR_FIXED | SP500_PIT | SP500_CURRENT | SPY_HOLDINGS_PIT   (default SP500_PIT)
- cost_side: 0.0075 | 0.01                                                (default 0.0075)
- delist_stress: BASE | -0.30 | -1.00                                     (default BASE)
- bootstrap_reps: 10000 (0 = sin bootstrap)    start / end: 2017-01-03 / 2026-11-30
- strict_prices: 1 (default; nada a precio viejo) | 0 (como Quantia, solo para diagnosticar P0)
Salida en Logs: V5INFO, V5WARN, V5REB|fecha|nav_mom|nombres, V5SUMMARY|json.
"""
import bisect
from datetime import date, datetime, timedelta
import json

import pandas as pd

import engine as E
import sp500_pit as PIT
import stats as S

try:
    import radar as RADAR
except ImportError:
    RADAR = None

CAPITAL = 1_000_000.0
UNIVERSES = ("RADAR_FIXED", "SP500_PIT", "SP500_CURRENT", "SPY_HOLDINGS_PIT")
HIST_BARS = 260


def norm(ticker) -> str:
    return str(ticker).upper().strip().replace("-", ".").replace("/", ".")


class Membership:
    def __init__(self):
        cur = set(norm(t) for t in PIT.BASE)
        self.dates = [PIT.BASE_DATE]
        self.sets = [frozenset(cur)]
        for d, add, rem in PIT.CHANGES:
            cur = (cur - set(norm(t) for t in rem)) | set(norm(t) for t in add)
            self.dates.append(d)
            self.sets.append(frozenset(cur))

    def at(self, d: date) -> frozenset:
        k = bisect.bisect_right(self.dates, d.isoformat()) - 1
        return self.sets[max(k, 0)]


class V5Momentum(QCAlgorithm):

    def _param(self, name: str, default: str) -> str:
        v = self.get_parameter(name)
        return default if v is None or str(v).strip() == "" else str(v).strip()

    def initialize(self):
        self.kind = self._param("universe", "SP500_PIT").upper()
        if self.kind not in UNIVERSES:
            raise ValueError(f"universe inválido: {self.kind}")
        self.cost = float(self._param("cost_side", "0.0075"))
        stress = self._param("delist_stress", "BASE").upper()
        self.stress = None if stress == "BASE" else float(stress)
        self.reps = int(self._param("bootstrap_reps", "10000"))
        self.strict = self._param("strict_prices", "1") != "0"     # 0 = como Quantia (solo diagnóstico P0)
        self.start_s = self._param("start", "2017-01-03")
        self.end_s = self._param("end", "2026-11-30")
        sd = datetime.strptime(self.start_s, "%Y-%m-%d")
        ed = datetime.strptime(self.end_s, "%Y-%m-%d") + timedelta(days=1)   # la barra del último día puede cerrar a medianoche
        self.set_start_date(sd.year, sd.month, sd.day)
        self.set_end_date(ed.year, ed.month, ed.day)
        self.set_cash(CAPITAL)

        us = self.universe_settings
        us.resolution = Resolution.DAILY
        us.fill_forward = False
        us.data_normalization_mode = DataNormalizationMode.ADJUSTED
        self.spy = self._add(Symbol.create("SPY", SecurityType.EQUITY, Market.USA))
        self.set_benchmark(self.spy)

        self.books = {"MOM": E.Book(CAPITAL, self.cost), "MIX": E.Book(CAPITAL, self.cost),
                      "EW": E.Book(CAPITAL, self.cost)}
        self.runner = E.Runner(self.books)
        self.px = {}                 # Symbol -> último cierre ajustado (ffill)
        self.dates, self.navs, self.spy_px = [], {k: [] for k in self.books}, []
        self.fixed, self.labels, self.etf_members = None, {}, set()
        self.members = None
        self.delisted, self.hist_lag, self.seen, self.with_data = [], 0, set(), set()
        self.coverage, self.unmatched = [], {}

        if self.kind == "SP500_PIT":
            self.members = Membership()
            self.add_universe(self._select_pit)
        elif self.kind == "SPY_HOLDINGS_PIT":
            self.add_universe(self.universe.etf(self.spy, self.universe_settings, self._select_etf))
        else:
            if self.kind == "RADAR_FIXED":
                if RADAR is None:
                    raise ValueError("falta radar.py (generarlo con scripts/v5_quantia_radar.py)")
                tickers = RADAR.TICKERS
            else:
                tickers = PIT.CURRENT
            self.fixed = set()
            for t in tickers:
                if norm(t) in E.NOT_LONGS:
                    continue
                # Resolución con el mapa de hoy: META trae la historia de FB, XYZ la de SQ.
                sym = self._add(Symbol.create(norm(t), SecurityType.EQUITY, Market.USA))
                self.fixed.add(sym)
                self.labels[sym] = t
        self.log(f"V5INFO|universe={self.kind}|cost_side={self.cost}|stress={stress}|reps={self.reps}|"
                 f"{self.start_s}->{self.end_s}|fixed={len(self.fixed or [])}|pit={PIT.SOURCE}|last={PIT.LAST_DATE}")

    def _add(self, sym):
        try:
            sec = self.add_security(sym, Resolution.DAILY, fill_forward=False,
                                    data_normalization_mode=DataNormalizationMode.ADJUSTED)
        except TypeError:
            sec = self.add_security(sym, Resolution.DAILY, False)
            sec.set_data_normalization_mode(DataNormalizationMode.ADJUSTED)
        return sec.symbol

    # ------------------------------------------------------------------ universo

    def _held(self):
        keys = set()
        for b in self.books.values():
            keys.update(k for k in b.qty if k != self.spy)
            if b.pending:
                keys.update(k for k, _ in b.pending if k != self.spy)
        return keys

    def _select_pit(self, fundamental):
        d = self.time.date()
        want = self.members.at(d) | self.members.at(d + timedelta(days=7))
        out = {f.symbol for f in fundamental if norm(f.symbol.value) in want}
        return list(out | self._held())

    def _select_etf(self, constituents):
        self.etf_members = {c.symbol for c in constituents if c.symbol is not None}
        return list(self.etf_members | self._held())

    def _is_member(self, sym, d: date) -> bool:
        if sym == self.spy or norm(sym.value) in E.NOT_LONGS:
            return False
        if self.fixed is not None:
            return sym in self.fixed
        if self.members is not None:
            return norm(sym.value) in self.members.at(d)
        return sym in self.etf_members

    def _label(self, sym) -> str:
        return self.labels.get(sym, sym.value)

    # ------------------------------------------------------------------ datos

    def on_data(self, data: Slice):
        for sym, dl in data.delistings.items():
            if dl.type == DelistingType.DELISTED and sym not in self.seen:
                self.seen.add(sym)
                price = self.px.get(sym)
                held = False
                for b in self.books.values():
                    if sym in b.qty:
                        held = True
                        if self.stress is not None:
                            b.haircut(sym, self.stress)
                        b.liquidate(sym, price)
                if held:
                    self.delisted.append(f"{self._label(sym)}@{self.time.date()}")
                self.px.pop(sym, None)
        if self.spy not in data.bars:
            return
        session = data.bars[self.spy].time.date()
        if session > datetime.strptime(self.end_s, "%Y-%m-%d").date():
            return
        today = {}
        for sym, bar in data.bars.items():
            if sym in self.seen:
                continue
            today[sym] = float(bar.close)
            self.px[sym] = float(bar.close)
            self.with_data.add(sym)

        def signal_fn():
            cands = [s for s in today if self._is_member(s, session)]
            if self.members is not None:
                fja = self.members.at(session) - E.NOT_LONGS
                got = {norm(s.value) for s in cands}
                self.coverage.append(len(got & fja) / len(fja) if fja else 0.0)
                for t in fja - got:
                    self.unmatched[t] = self.unmatched.get(t, 0) + 1
            if len(cands) < E.MIN_UNIVERSE:
                return {}
            scores = self._scores(cands, session)
            names = E.select_top(scores)
            if not names:
                return {}
            ew = sorted(cands, key=lambda s: self._label(s))
            self.log("V5REB|{}|{:.2f}|{}".format(session, self.books["MOM"].equity(self.px),
                                                 " ".join(self._label(s) for s in names)))
            k = len(names)
            return {"MOM": [(s, None) for s in names],
                    # SPY vuelve exacto al 50% en cada rebalanceo (banda 0); los nombres siguen la regla A.
                    "MIX": [(self.spy, 0.5, 0.0)] + [(s, 0.5 / k) for s in names],
                    "EW": [(s, None) for s in ew]}

        # Modo estricto: nada se opera a precio viejo (solo claves con cierre hoy).
        navs = self.runner.step(self.px, signal_fn, fresh=set(today) if self.strict else None)
        self.dates.append(session)
        for k, v in navs.items():
            self.navs[k].append(v)
        self.spy_px.append(self.px[self.spy])

    def _scores(self, cands, session) -> dict:
        """Cierres en t, t−21 y t−252 sobre el calendario de SPY (sin ffill), todo desde una misma llamada."""
        h = self.history([self.spy] + cands, HIST_BARS, Resolution.DAILY)
        if h is None or h.empty or "close" not in h.columns:
            self.log(f"V5WARN|{session}|historia vacía")
            return {}
        close = h["close"]
        by_key = {str(s): s for s in [self.spy] + cands}
        by_key.update({str(s.id): s for s in [self.spy] + cands})
        series = {}
        for key in close.index.get_level_values(0).unique():
            sym = key if key in by_key.values() else by_key.get(str(key))
            if sym is None:
                continue
            s = close.loc[key]
            series[sym] = {pd.Timestamp(t).date(): float(v) for t, v in s.items()}
        spy = series.get(self.spy, {})
        times = sorted(spy)
        if len(times) < E.LOOKBACK + 1:
            return {}
        last = times[-1]
        if not (last == session or last == session + timedelta(days=1)):
            self.hist_lag += 1
            self.log(f"V5WARN|{session}|historia termina en {last}")
        t0, t21, t252 = times[-1], times[-1 - E.SKIP], times[-1 - E.LOOKBACK]
        out = {}
        for sym in cands:
            ser = series.get(sym, {})
            out[sym] = E.momentum_score(ser.get(t0), ser.get(t21), ser.get(t252))
        return out

    # ------------------------------------------------------------------ cierre

    def on_end_of_algorithm(self):
        if len(self.dates) < 300:
            self.log(f"V5WARN|corrida corta ({len(self.dates)} ruedas): sin resumen completo")
        series = {"MOM": self.navs["MOM"], "EW": self.navs["EW"], "MIX": self.navs["MIX"], "SPY": self.spy_px}
        out = {"universe": self.kind, "cost_side": self.cost, "start": self.start_s, "end": self.end_s,
               "strict_prices": self.strict,
               "delist_stress": "BASE" if self.stress is None else self.stress,
               "sessions": len(self.dates), "first": str(self.dates[0]) if self.dates else None,
               "last": str(self.dates[-1]) if self.dates else None, "hist_lag": self.hist_lag,
               "delisted_held": len(self.delisted), "pit_source": PIT.SOURCE, "pit_last": PIT.LAST_DATE,
               "turnover": {k: b.traded / CAPITAL for k, b in self.books.items()},
               "trades": {k: b.trades for k, b in self.books.items()},
               "deferred": {k: b.deferred for k, b in self.books.items()}}
        if self.coverage:
            cov = sorted(self.coverage)
            out["pit_coverage"] = {"min": cov[0], "median": cov[len(cov) // 2], "signals": len(cov)}
            out["pit_unmatched_top"] = sorted(self.unmatched.items(), key=lambda kv: -kv[1])[:60]
        if self.fixed is not None:
            out["fixed_without_data"] = sorted(self._label(s) for s in self.fixed if s not in self.with_data)
        try:
            out["summary"] = S.summarize(self.dates, series)
            out["criteria"] = S.criteria(out["summary"])
            if self.reps > 0:
                out["bootstrap"] = S.bootstrap(series, reps=self.reps)
        except Exception as exc:   # corridas cortas (smoke) pueden no cubrir los subperíodos
            out["error"] = repr(exc)
        if self.delisted:
            self.log("V5INFO|deslistadas en cartera|" + " ".join(self.delisted[:200]))
        self.log("V5SUMMARY|" + json.dumps(out, default=str, separators=(",", ":")))
        c = out.get("criteria", {})
        for k in ("C1", "C2", "C2b"):
            if k in c:
                self.set_runtime_statistic(k, "PASA" if c[k] else "NO")
