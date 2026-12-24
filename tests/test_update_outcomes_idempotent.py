"""update_outcomes no reescribe outcomes ya guardados ni cuenta filas sin cambios (48/48)."""
import asyncio
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone

from src.collector import db as dbmod
from src.collector.db import PortfolioDatabase


class _Conn:
    def __init__(self, status):
        self.status = status
        self.calls = []

    async def fetch(self, *_args):
        return [dict(id=7, ticker="AMD", price_at_decision=100.0,
                     decided_at=datetime.now(timezone.utc) - timedelta(days=12), decision="BUY")]

    async def execute(self, *args):
        self.calls.append(args)
        return self.status


class _Pool:
    def __init__(self, conn):
        self.conn = conn

    @asynccontextmanager
    async def acquire(self):
        yield self.conn


async def _value(v):
    return v


def _db(status):
    db = PortfolioDatabase("postgresql://unused")
    conn = _Conn(status)
    db._pool = _Pool(conn)
    db._ensure_outcome_horizon_columns = lambda _c: _value(None)
    db.get_market_candles = lambda *a, **k: _value([{"ts": datetime.now(timezone.utc), "close_price": 101.0}])
    db._corporate_action_adjusted_outcome_inputs = lambda **k: _value((k["entry_price"], k["candles"], 1.0))
    db._assess_outcome_basis = lambda **k: (dbmod.CANONICAL_OUTCOME_BASIS, 1.0)
    db._compute_directional_outcomes = lambda **k: _value({"outcome_5d": 0.01, "outcome_10d": 0.02})
    db._next_executable_reference = lambda **k: (None, None, None)
    return db, conn


def test_existing_outcomes_are_kept_and_only_missing_horizons_fill():
    db, conn = _db("UPDATE 1")
    assert asyncio.run(db.update_outcomes()) == 1
    sql = conn.calls[-1][0]
    assert "COALESCE(outcome_5d, $2)" in sql and "COALESCE($2, outcome_5d)" not in sql
    assert "outcome_5d IS NULL AND $2::float8 IS NOT NULL" in sql


def test_row_without_new_values_is_not_counted():
    db, conn = _db("UPDATE 0")
    assert asyncio.run(db.update_outcomes()) == 0
    assert len(conn.calls) == 1
