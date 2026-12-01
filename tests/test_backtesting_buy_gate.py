"""buy_gate=EVENTO del backtest: compras solo con evento de /ashadow; sin red, broker ni base."""
import inspect
import json
import tempfile
import unittest
from datetime import date, datetime
from pathlib import Path
from types import SimpleNamespace as NS

import numpy as np
import pandas as pd

from src.analysis import buy_triggers as bt
from src.analysis.enums import DecisionType
from src.analysis.execution_planner import derive_decision_intents, reconcile_funding
from src.backtesting.rotation import install_rotation_policy
from src.backtesting.spec import ROTATION_DEFAULTS, parse_spec, rotation_overrides


class FakeCalendar:
    def __init__(self, allowed):
        self.allowed = allowed            # {fecha: {ticker: [disparadores]}}
        self.calls = []

    def triggers_for(self, ticker, day):
        self.calls.append((ticker, day))
        return self.allowed.get(day, {}).get(ticker, [])


class BuyGateRotationTests(unittest.TestCase):
    def setUp(self):
        self.now = datetime.fromisoformat('2026-11-03T13:00:00-03:00')
        self.spec = dict(sessions=['2026-11-02', '2026-11-03'], cutoffs=['2026-11-02T11:00:00-03:00'],
                         startup='cartera')
        self.book = NS(fills=[])

        def derive(*args, **kwargs):
            return []

        def funding(*args, **kwargs):
            return inspect.signature(reconcile_funding).bind(*args, **kwargs).arguments
        self.engine = NS(derive_decision_intents=derive, reconcile_funding=funding)

    def install(self, calendar, **overrides):
        self.spec['rotation_overrides'] = dict(buy_gate='EVENTO', **overrides)
        return install_rotation_policy(self.engine, self.spec, self.book, lambda: self.now, event_calendar=calendar)

    def decision(self, ticker, action=DecisionType.BUY):
        return NS(ticker=ticker, action=action, reason_primary='score', reason_secondary='', sell_cause=None,
                  block_code=None, data_quality={})

    def fund(self, decisions=(), **kwargs):
        return self.engine.reconcile_funding(decisions=list(decisions), current_positions={}, cash_before=3000000,
                                             portfolio_value_ars=3000000, gate='OPEN', **kwargs)

    def test_buy_without_event_waits_and_with_event_passes(self):
        cal = FakeCalendar({date(2026, 11, 3): {'GE': ['ruptura55']}})
        audit = self.install(cal)
        out = self.fund([self.decision('GE'), self.decision('AMD'), self.decision('VIST', DecisionType.SELL_PARTIAL)])
        actions = {d.ticker: d.action for d in out['decisions']}
        self.assertEqual(actions['GE'], DecisionType.BUY)
        self.assertEqual(actions['AMD'], DecisionType.WATCH)
        self.assertEqual(actions['VIST'], DecisionType.SELL_PARTIAL)          # las ventas no se tocan
        amd = next(d for d in out['decisions'] if d.ticker == 'AMD')
        self.assertEqual(amd.reason_primary, 'BACKTEST_WAIT: buy_gate')
        self.assertEqual({(a['ticker'], a['policy']) for a in audit}, {('GE', 'buy_gate_pass'), ('AMD', 'buy_gate')})
        self.assertEqual(next(a for a in audit if a['ticker'] == 'GE')['triggers'], ['ruptura55'])
        self.assertTrue(all(day == date(2026, 11, 3) for _, day in cal.calls))   # fecha ART del corte

    def test_external_buys_are_gated_too(self):
        self.install(FakeCalendar({date(2026, 11, 3): {'AAA': ['pullback']}}))
        cands = [dict(ticker='AAA', reason='Radar elegible: Abrir posición'), dict(ticker='BBB', reason='Radar elegible: Abrir posición')]
        self.assertEqual([c['ticker'] for c in self.fund(external_buys=cands)['external_buys']], ['AAA'])

    def test_cooldown_has_priority_and_score_gate_is_the_control(self):
        self.assertEqual(ROTATION_DEFAULTS['buy_gate'], 'SCORE')
        self.spec['rotation_overrides'] = {}
        self.assertIsNone(install_rotation_policy(self.engine, self.spec, self.book, lambda: self.now))
        self.book.fills.append(dict(ticker='GE', side='SELL', filled_at='2026-11-02T14:00:00+00:00'))
        audit = self.install(FakeCalendar({date(2026, 11, 3): {'GE': ['rs_cruce']}}), redeploy_cooldown_sessions=3)
        out = self.fund([self.decision('GE')])
        self.assertEqual(out['decisions'][0].reason_primary, 'BACKTEST_WAIT: redeploy_cooldown_sessions')
        self.assertEqual([a['policy'] for a in audit], ['redeploy_cooldown_sessions'])

    def test_missing_capture_is_an_error_not_a_silent_control(self):
        self.spec['rotation_overrides'] = dict(buy_gate='EVENTO')
        with self.assertRaises(ValueError):
            install_rotation_policy(self.engine, self.spec, self.book, lambda: self.now)

    def test_spec_parses_and_validates_buy_gate(self):
        now = datetime.fromisoformat('2026-11-30T19:00:00-03:00')
        spec = parse_spec('desde=01/10/2026 hasta=27/11/2026 arranque=cartera buy_gate=evento', now)
        self.assertEqual(spec['rotation_overrides'], {'buy_gate': 'EVENTO'})
        self.assertEqual(rotation_overrides(spec)['buy_gate'], 'EVENTO')
        with self.assertRaises(ValueError):
            parse_spec('desde=01/10/2026 hasta=27/11/2026 buy_gate=siempre', now)


def _panel(n=320):
    rng = np.random.RandomState(2)
    idx = pd.bdate_range('2025-08-01', periods=n)
    c = {'SPY': 400 * np.cumprod(1 + np.full(n, 0.0003))}
    for i in range(22):
        c[f'N{i:02d}'] = 50 * np.cumprod(1 + rng.normal(0.0002, 0.01, n))
    brk = np.full(n, 100.0) + rng.normal(0, 0.3, n)
    brk[-5] = 107.0                    # ruptura 4 ruedas antes del final
    c['BRK'] = brk
    close = pd.DataFrame(c, index=idx)
    vol = pd.DataFrame(1e6, index=idx, columns=close.columns)
    vol.loc[idx[-5], 'BRK'] = 3e6
    return {'Close': close, 'High': close * 1.005, 'Low': close * 0.995, 'Volume': vol}


class EventCalendarTests(unittest.TestCase):
    def test_point_in_time_window(self):
        panel = _panel()
        idx = panel['Close'].index
        cal = bt.EventCalendar(panel, {'BRKD': 'BRK'})
        event_day = idx[-5].date()
        self.assertNotIn('ruptura55', cal.triggers_for('BRKD', event_day))        # el mismo día no se ve
        self.assertIn('ruptura55', cal.triggers_for('BRKD', idx[-4].date()))      # al día siguiente sí
        self.assertIn('ruptura55', cal.triggers_for('BRKD', idx[-2].date()))      # 3 ruedas previas
        self.assertNotIn('ruptura55', cal.triggers_for('BRKD', idx[-1].date()))   # 4 ruedas: vencido
        self.assertEqual(cal.symbol('BRKD'), 'BRK')

    def test_capture_roundtrip_and_requires_spy(self):
        panel = _panel()
        with tempfile.TemporaryDirectory() as tmp:
            dest = Path(tmp)
            obs = [dict(name='daily_candles', rows=[dict(ticker='BRK', asset_type='CEDEAR')]),
                   dict(name='intraday_points', rows=[dict(ticker='N00', asset_type='CEDEAR')])]
            (dest / 'research_data_capture.json').write_text(json.dumps(dict(observations=obs)))
            spec = dict(start='2026-10-01', asof='2026-11-27T17:00:00-03:00', tickers=[])
            seen = {}

            def fetch(symbols, start, end):
                seen.update(symbols=set(symbols), start=start, end=end)
                return {k: v[[s for s in v.columns if s in symbols]] for k, v in panel.items()}
            n = bt.capture_usd_ohlcv(spec, dest, fetch=fetch)
            self.assertEqual(seen['symbols'], {'BRK', 'N00', 'SPY'})
            self.assertEqual(seen['end'], date(2026, 11, 28))
            self.assertLess(seen['start'], date(2025, 10, 1))
            self.assertEqual(n, 3)
            cal = bt.EventCalendar.from_file(dest / bt.USD_OHLCV_FILE)
            self.assertEqual(len(cal.index), len(panel['Close']))

            def no_spy(symbols, start, end):
                return {k: v[['BRK']] for k, v in panel.items()}
            with self.assertRaises(ValueError):
                bt.capture_usd_ohlcv(spec, dest, fetch=no_spy)


if __name__ == '__main__':
    unittest.main()


class FakeMomentum:
    def __init__(self, lists):
        self.lists = lists                       # {fecha: [tickers locales]}

    def tickers_before(self, day):
        return list(self.lists.get(day, []))

    def list_before(self, day):
        return list(self.lists.get(day, []))


class MomentumGateTests(BuyGateRotationTests):
    def install_m(self, lists, **overrides):
        self.spec['rotation_overrides'] = dict(buy_gate='MOMENTUM', **overrides)
        self.book = NS(fills=[], qty={'GE': 0, 'AMD': 0, 'NEW1': 0, 'NEW2': 0},
                       mark=lambda t, now: (1000.0 if t != 'NEW2' else (_ for _ in ()).throw(ValueError('sin precio')), {}))
        return install_rotation_policy(self.engine, self.spec, self.book, lambda: self.now,
                                       event_calendar=FakeMomentum(lists))

    def test_planner_buys_outside_list_wait_and_list_enters_as_external_buys(self):
        audit = self.install_m({date(2026, 11, 3): ['GE', 'NEW1', 'NEW2', 'NOTINBOOK']})
        out = self.fund([self.decision('GE'), self.decision('AMD'), self.decision('VIST', DecisionType.SELL_PARTIAL)],
                        external_buys=[dict(ticker='RADAR', reason='Radar elegible: Abrir posición')])
        actions = {d.ticker: d.action for d in out['decisions']}
        self.assertEqual(actions['GE'], DecisionType.BUY)
        self.assertEqual(actions['AMD'], DecisionType.WATCH)
        self.assertEqual(actions['VIST'], DecisionType.SELL_PARTIAL)          # las ventas del bot siguen
        ext = out['external_buys']
        self.assertEqual([e['ticker'] for e in ext], ['NEW1'])               # GE ya decidido; NEW2 sin precio; fuera del replay no
        self.assertAlmostEqual(ext[0]['amount_ars'], 3000000 / 4)
        self.assertGreaterEqual(ext[0]['score'], 0.08)
        self.assertIn(('NEW2', 'momentum_sin_precio'), {(a['ticker'], a['policy']) for a in audit})

    def test_momentum_applies_from_first_cut_even_from_cash(self):
        self.spec['startup'] = 'nativo'
        self.now = datetime.fromisoformat(self.spec['cutoffs'][0])
        self.install_m({date(2026, 11, 2): ['NEW1']})
        out = self.fund(external_buys=[dict(ticker='RADAR', reason='Radar elegible: Abrir posición')])
        self.assertEqual([e['ticker'] for e in out['external_buys']], ['NEW1'])

    def test_spec_accepts_momentum(self):
        now = datetime.fromisoformat('2026-11-30T19:00:00-03:00')
        spec = parse_spec('ruedas=120 hasta=30/11/2026 arranque=nativo capital=6m buy_gate=momentum', now)
        self.assertEqual(spec['rotation_overrides'], {'buy_gate': 'MOMENTUM'})
