import json
import tempfile
import unittest
from datetime import datetime, timedelta
from pathlib import Path
from unittest.mock import AsyncMock, patch

from src.backtesting import capture, parity
from src.backtesting.bridge import prepare_spec
from src.backtesting.ledger import D, Ledger
from src.backtesting.spec import parse_spec
from tests.test_backtesting_capture import CursorConnection, quote

T = datetime.fromisoformat('2026-08-13T11:00:00-03:00')
NOW = datetime.fromisoformat('2026-10-27T18:00:00-03:00')

# The engine call the replay made before parity: arranque=nativo/radar must keep it.
LEGACY_CALL = dict(tickers_override=[], period='1y', no_telegram=True, no_llm=True, no_sentiment=False,
                   no_optimizer=False, skip_radar=False, no_persist=True, run_intent='exploratory')


def book():
    rows = {'intraday_points': [dict(ticker=t, asset_type='CEDEAR', currency='ARS', ts=(T - timedelta(minutes=5)).isoformat(),
                                     last_price=p) for t, p in (('AMD', 100), ('NVDA', 50))],
            'daily_candles': []}
    return Ledger(rows, ['AMD', 'NVDA'], initial_cash=3000000)


class ProductionFlags(unittest.TestCase):
    def test_parity_uses_the_production_contract_flags(self):
        kwargs = parity.production_engine_kwargs()
        self.assertTrue(kwargs['no_radar'])  # /analisis_full v2: no radar
        self.assertTrue(kwargs['no_llm'])
        self.assertFalse(kwargs['skip_radar'])
        self.assertFalse(kwargs['no_sentiment'])
        self.assertFalse(kwargs['no_optimizer'])

    def test_unknown_production_flag_is_never_dropped(self):
        with self.assertRaisesRegex(ValueError, 'UNKNOWN_PRODUCTION_FLAG'):
            parity.production_engine_kwargs(['scripts/run_analysis.py', '--no-llm', '--nuevo-flag'])

    def test_valued_flags_are_skipped_with_their_value(self):
        kwargs = parity.production_engine_kwargs(
            ['scripts/run_analysis.py', '--no-llm', '--owner-chat-id', '42', '--run-intent', 'formal_plan'])
        self.assertTrue(kwargs['no_llm'])
        self.assertFalse(kwargs['no_radar'])

    def test_replay_kwargs_parity_vs_legacy(self):
        self.assertEqual(parity.replay_engine_kwargs(dict(startup='cartera')),
                         {**parity.REPLAY_ISOLATION, **parity.production_engine_kwargs()})
        for mode in ('nativo', 'radar'):
            legacy = parity.replay_engine_kwargs(dict(startup=mode))
            self.assertEqual(legacy, LEGACY_CALL)
            self.assertFalse(legacy.get('no_radar', False))


class Spec(unittest.TestCase):
    def test_parity_spec_disables_the_cash_bridge(self):
        s = parse_spec('arranque=cartera', NOW)
        self.assertEqual(s['startup'], 'cartera')
        self.assertEqual(s['variant'], parity.PARITY_VARIANT)
        self.assertEqual(s['methodology'], parity.PARITY_METHODOLOGY)
        self.assertEqual(s['cash_start_policy'], 'DISABLED')
        self.assertEqual(prepare_spec(s), s)  # the worker re-prepares queued specs

    def test_legacy_modes_keep_their_methodology(self):
        self.assertEqual(parse_spec('arranque=radar', NOW)['cash_start_policy'], 'ELIGIBLE_RADAR_V1')
        self.assertEqual(parse_spec('', NOW)['variant'], 'FULL_CASH_START')

    def test_parity_description_does_not_show_an_unused_capital(self):
        from src.backtesting.spec import describe
        self.assertIn('Capital: cartera real al primer corte', describe(parse_spec('arranque=cartera', NOW)))
        self.assertIn('Capital ARS', describe(parse_spec('', NOW)))

    def test_report_alert_matches_the_startup(self):
        from src.backtesting.report import startup_alert
        self.assertTrue(startup_alert(parse_spec('arranque=cartera', NOW)).startswith('PARIDAD CON PRODUCCIÓN'))
        self.assertTrue(startup_alert(parse_spec('', NOW)).startswith('Arranque desde efectivo'))

    def test_parity_returns_are_measured_on_the_cloned_nav(self):
        from src.backtesting.report import effective_capital
        spec = parse_spec('arranque=cartera', NOW)
        self.assertEqual(effective_capital(spec, dict(nav_ars=2421928.35)), 2421928.35)
        with self.assertRaisesRegex(ValueError, 'PARITY_START_PORTFOLIO_MISSING'):
            effective_capital(spec, None)
        self.assertEqual(effective_capital(parse_spec('', NOW), None), 3000000.0)

    def test_single_day_reference_does_not_break_the_summary(self):
        from src.backtesting.report import reference_line
        self.assertEqual(reference_line(dict(status='COMPLETE', ticker='SPY', reference=None)), '')

    def test_unknown_startup_is_rejected(self):
        with self.assertRaises(ValueError):
            parse_spec('arranque=otro', NOW)


class Clone(unittest.TestCase):
    def test_real_snapshot_becomes_the_starting_book(self):
        b = book()
        row = dict(snapshot_id=7, scraped_at=T.isoformat(), cash=1000.0, positions=json.dumps([
            dict(ticker='AMD', currency='ARS', quantity=10, market_value=1000),
            dict(ticker='NVDA', currency='ARS', quantity=2.7, market_value=135),  # floors to 2
            dict(ticker='AAPL', currency='ARS', quantity=5, market_value=500),  # not in the universe
            dict(ticker='GD30', currency='USD', quantity=3, market_value=300),
            dict(ticker='NVDA2', currency='ARS', quantity=0.4, market_value=20),
        ]))
        info = parity.clone_start_portfolio(b, row)
        self.assertEqual((b.qty['AMD'], b.qty['NVDA']), (10, 2))
        self.assertEqual(b.basis['AMD'], D(1000))
        self.assertEqual(b.cash, D(1000))
        self.assertEqual(b.initial_cash, D(1000) + D(1000) + D(100))
        self.assertEqual({x['ticker']: x['reason'] for x in info['excluded']},
                         {'AAPL': 'NOT_IN_UNIVERSE', 'GD30': 'NOT_ARS', 'NVDA2': 'NOT_IN_UNIVERSE'})
        self.assertEqual(info['positions'], 2)
        self.assertAlmostEqual(info['excluded_share'], 820 / (2100 + 820))

    def test_snapshot_after_split_is_not_split_again(self):
        b = book()
        split = dict(id=1, ticker='AMD', asset_type='CEDEAR', currency='ARS', is_active=True,
                     quantity_factor=10.0, effective_at=(T - timedelta(days=30)).isoformat(),
                     event_created_at=(T - timedelta(days=30)).isoformat(),
                     effect_created_at=(T - timedelta(days=30)).isoformat(),
                     event_updated_at=(T - timedelta(days=30)).isoformat(),
                     effect_updated_at=(T - timedelta(days=30)).isoformat())
        later = dict(split, id=2, quantity_factor=2.0, effective_at=(T + timedelta(days=1)).isoformat(),
                     event_created_at=T.isoformat(), effect_created_at=T.isoformat(),
                     event_updated_at=T.isoformat(), effect_updated_at=T.isoformat())
        b.rows['corporate_effects'] = [split, later]
        parity.clone_start_portfolio(b, dict(scraped_at=T.isoformat(), cash=0, positions=[
            dict(ticker='AMD', currency='ARS', quantity=15, market_value=1500)]))
        b.apply_corporate(T + timedelta(hours=2))
        self.assertEqual(b.qty['AMD'], 15)            # el split anterior ya está en el snapshot
        b.apply_corporate(T + timedelta(days=2))
        self.assertEqual(b.qty['AMD'], 30)            # el posterior sí se aplica

    def test_position_without_price_is_excluded_not_invented(self):
        b = book()
        row = dict(scraped_at=(T - timedelta(days=2)).isoformat(), cash=0,
                   positions=[dict(ticker='AMD', currency='ARS', quantity=1, market_value=100)])
        info = parity.clone_start_portfolio(b, row)
        self.assertEqual(b.qty['AMD'], 0)
        self.assertEqual(info['excluded'][0]['reason'], 'NO_PRICE')


class Capture(unittest.IsolatedAsyncioTestCase):
    async def _run(self, source, startup, owner=None):
        conn = CursorConnection(source)
        spec = dict(start='2026-07-01', asof='2026-09-25T17:00:00-03:00', tickers=[], startup=startup,
                    cutoffs=['2026-07-01T11:00:00-03:00'])
        with tempfile.TemporaryDirectory() as tmp, \
                patch.object(capture.asyncpg, 'connect', new=AsyncMock(return_value=conn)):
            result = await capture.capture_database('postgresql://test', spec, Path(tmp), owner=owner)
        return result, conn

    @staticmethod
    def _market(snapshot_rows):
        def source(sql):
            if 'FROM market_candles' in sql: return iter([{'ticker': 'AMD', 'close_price': 100}])
            if 'FROM market_prices' in sql: return iter([quote()])
            if 'FROM portfolio_snapshots' in sql: return iter(snapshot_rows)
            return iter([])
        return source

    async def test_parity_captures_the_last_snapshot_before_the_first_cut(self):
        result, conn = await self._run(self._market([{'snapshot_id': 1, 'positions': '[]'}]), 'cartera', owner=42)
        self.assertEqual(result['start_portfolio'], 1)
        sql, args, _ = next(c for c in conn.calls if 'FROM portfolio_snapshots' in c[0])
        # The SQL that reaches Postgres: capture_observation appends LIMIT 2. A second
        # top-level LIMIT was a syntax error in production (corrida 722d5553, 29/11).
        self.assertTrue(sql.endswith(') latest LIMIT 2'), sql[-40:])
        self.assertEqual(sql.count('LIMIT'), 2)
        first = datetime.fromisoformat('2026-07-01T11:00:00-03:00')
        self.assertEqual(args, (first, first - timedelta(days=parity.START_SNAPSHOT_MAX_AGE_DAYS), 42))
        self.assertIn('ORDER BY s.scraped_at DESC', sql)

    async def test_parity_without_snapshot_is_not_evaluable(self):
        with self.assertRaisesRegex(ValueError, 'arranque=cartera'):
            await self._run(self._market([]), 'cartera')

    async def test_legacy_modes_do_not_read_portfolios(self):
        result, conn = await self._run(self._market([]), 'nativo')
        self.assertNotIn('start_portfolio', result)
        self.assertFalse(any('FROM portfolio_snapshots' in c[0] for c in conn.calls))


class Reanchor(unittest.TestCase):
    def test_anchor_per_cut_only_in_portfolio_mode(self):
        self.assertTrue(parse_spec('arranque=cartera anclar=corte', NOW)['reanchor'])
        self.assertNotIn('reanchor', parse_spec('arranque=cartera', NOW))
        with self.assertRaises(ValueError):
            parse_spec('arranque=nativo anclar=corte', NOW)

    def test_reset_discards_the_simulated_book(self):
        b = book()
        b.qty['NVDA'] = 99
        parity.clone_start_portfolio(b, dict(scraped_at=T.isoformat(), cash=10, positions=[
            dict(ticker='AMD', currency='ARS', quantity=1, market_value=100)]), reset=True)
        self.assertEqual((b.qty['AMD'], b.qty['NVDA']), (1, 0))


class ReanchorCapture(Capture):
    async def test_reanchor_captures_one_snapshot_per_cut(self):
        conn = CursorConnection(self._market([{'cutoff': '2026-07-01T14:00:00+00:00', 'positions': '[]'}]))
        spec = dict(start='2026-07-01', asof='2026-09-25T17:00:00-03:00', tickers=[], startup='cartera',
                    reanchor=True, cutoffs=['2026-07-01T11:00:00-03:00', '2026-07-01T16:00:00-03:00'])
        with tempfile.TemporaryDirectory() as tmp, \
                patch.object(capture.asyncpg, 'connect', new=AsyncMock(return_value=conn)):
            result = await capture.capture_database('postgresql://test', spec, Path(tmp), owner=1)
        self.assertEqual(result['cut_portfolios'], 1)
        sql, args, _ = next(c for c in conn.calls if 'CROSS JOIN LATERAL' in c[0])
        self.assertEqual(len(args[0]), 2)
        self.assertTrue(sql.endswith('LIMIT 3'))
