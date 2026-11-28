"""Ledger SQLite append-only del fondo sombra.

Todas las tablas del ledger rechazan UPDATE y DELETE por trigger. El estado
(posiciones, cash, estado de órdenes) se deriva siempre de los asientos.
"""
from __future__ import annotations

import json
import sqlite3
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import date
from decimal import Decimal
from pathlib import Path

from .models import EPS, ZERO, Bar, CorporateAction, D

LEDGER_TABLES = [
    "accounts", "cash_flows", "income", "plans", "orders", "order_events", "fills",
    "stops", "targets", "nav_daily", "journal", "alerts", "price_bars", "price_actions",
    "asset_info", "runs", "agent_runs", "gem_runs", "gem_cards", "x_items",
]

SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);

CREATE TABLE IF NOT EXISTS accounts (
    account_id TEXT PRIMARY KEY,
    core_pct TEXT NOT NULL,
    description TEXT NOT NULL,
    rules_version TEXT NOT NULL,
    config_hash TEXT NOT NULL,
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS cash_flows (
    id INTEGER PRIMARY KEY,
    account_id TEXT NOT NULL REFERENCES accounts(account_id),
    ts TEXT NOT NULL,
    session_date TEXT NOT NULL,
    week_key TEXT NOT NULL,
    kind TEXT NOT NULL CHECK (kind = 'DEPOSIT'),
    sleeve TEXT NOT NULL CHECK (sleeve IN ('CORE','SAT')),
    amount TEXT NOT NULL CHECK (CAST(amount AS REAL) > 0),
    UNIQUE (account_id, week_key, sleeve)
);

CREATE TABLE IF NOT EXISTS income (
    id INTEGER PRIMARY KEY,
    account_id TEXT NOT NULL,
    position_id TEXT NOT NULL,
    sleeve TEXT NOT NULL,
    symbol TEXT NOT NULL,
    ex_date TEXT NOT NULL,
    shares TEXT NOT NULL,
    per_share TEXT NOT NULL,
    gross TEXT NOT NULL,
    withholding TEXT NOT NULL,
    net TEXT NOT NULL CHECK (CAST(net AS REAL) >= 0),
    UNIQUE (position_id, ex_date)
);

CREATE TABLE IF NOT EXISTS plans (
    plan_id TEXT PRIMARY KEY,
    account_id TEXT NOT NULL,
    plan_hash TEXT NOT NULL,
    schema_version TEXT NOT NULL,
    created_at TEXT NOT NULL,
    recorded_at TEXT NOT NULL,
    source_agent TEXT NOT NULL,
    raw_json TEXT NOT NULL,
    result_json TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS orders (
    order_id TEXT PRIMARY KEY,
    account_id TEXT NOT NULL,
    plan_id TEXT,
    sleeve TEXT NOT NULL CHECK (sleeve IN ('CORE','SAT')),
    symbol TEXT NOT NULL,
    side TEXT NOT NULL CHECK (side IN ('BUY','SELL')),
    order_type TEXT NOT NULL CHECK (order_type IN ('MARKET','LIMIT')),
    time_in_force TEXT NOT NULL CHECK (time_in_force IN ('DAY','GTC')),
    amount_usd TEXT,
    shares_req TEXT,
    sell_all INTEGER NOT NULL DEFAULT 0,
    limit_price TEXT,
    stop_price TEXT,
    targets_json TEXT NOT NULL DEFAULT '[]',
    ts_decision TEXT NOT NULL,
    ref_price TEXT,
    reason TEXT NOT NULL,
    source_agent TEXT NOT NULL,
    gate_result TEXT NOT NULL CHECK (gate_result IN ('ACCEPTED','REJECTED')),
    gate_reasons TEXT NOT NULL DEFAULT '[]'
);

CREATE TABLE IF NOT EXISTS order_events (
    id INTEGER PRIMARY KEY,
    order_id TEXT NOT NULL REFERENCES orders(order_id),
    ts TEXT NOT NULL,
    session_date TEXT,
    status TEXT NOT NULL CHECK (status IN
        ('PENDING','REJECTED','FILLED','EXPIRED','CANCELLED','SPLIT_ADJUSTED')),
    detail TEXT NOT NULL DEFAULT '{}'
);

CREATE TABLE IF NOT EXISTS fills (
    id INTEGER PRIMARY KEY,
    order_id TEXT,
    account_id TEXT NOT NULL,
    position_id TEXT NOT NULL,
    sleeve TEXT NOT NULL,
    symbol TEXT NOT NULL,
    side TEXT NOT NULL CHECK (side IN ('BUY','SELL','SPLIT')),
    session_date TEXT NOT NULL,
    fill_rule TEXT NOT NULL,
    raw_price TEXT NOT NULL,
    price TEXT NOT NULL,
    shares TEXT NOT NULL CHECK (CAST(shares AS REAL) > 0),
    gross TEXT NOT NULL,
    fee TEXT NOT NULL,
    reason TEXT NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS stops (
    id INTEGER PRIMARY KEY,
    position_id TEXT NOT NULL,
    account_id TEXT NOT NULL,
    symbol TEXT NOT NULL,
    ts TEXT NOT NULL,
    session_date TEXT,
    kind TEXT NOT NULL CHECK (kind IN ('INITIAL','RAISE','SPLIT_ADJUST')),
    stop_price TEXT NOT NULL CHECK (CAST(stop_price AS REAL) > 0),
    reason TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS targets (
    id INTEGER PRIMARY KEY,
    position_id TEXT NOT NULL,
    account_id TEXT NOT NULL,
    ts TEXT NOT NULL,
    targets_json TEXT NOT NULL,
    reason TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS nav_daily (
    account_id TEXT NOT NULL,
    session_date TEXT NOT NULL,
    nav TEXT NOT NULL,
    cash TEXT NOT NULL,
    invested TEXT NOT NULL,
    core_value TEXT NOT NULL,
    sat_value TEXT NOT NULL,
    flows TEXT NOT NULL,
    twr_index TEXT NOT NULL,
    stale_prices TEXT NOT NULL DEFAULT '[]',
    PRIMARY KEY (account_id, session_date)
);

CREATE TABLE IF NOT EXISTS journal (
    id INTEGER PRIMARY KEY,
    account_id TEXT,
    ts TEXT NOT NULL,
    session_date TEXT,
    kind TEXT NOT NULL,
    text TEXT NOT NULL,
    refs_json TEXT NOT NULL DEFAULT '{}'
);

CREATE TABLE IF NOT EXISTS alerts (
    id INTEGER PRIMARY KEY,
    account_id TEXT NOT NULL,
    ts TEXT NOT NULL,
    kind TEXT NOT NULL,
    symbol TEXT NOT NULL,
    detail TEXT NOT NULL,
    dedupe_key TEXT NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS price_bars (
    symbol TEXT NOT NULL,
    session_date TEXT NOT NULL,
    open TEXT NOT NULL, high TEXT NOT NULL, low TEXT NOT NULL, close TEXT NOT NULL,
    volume TEXT NOT NULL,
    source TEXT NOT NULL,
    fetched_at TEXT NOT NULL,
    PRIMARY KEY (symbol, session_date)
);

CREATE TABLE IF NOT EXISTS price_actions (
    symbol TEXT NOT NULL,
    ex_date TEXT NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('SPLIT','DIVIDEND')),
    value TEXT NOT NULL,
    source TEXT NOT NULL,
    fetched_at TEXT NOT NULL,
    PRIMARY KEY (symbol, ex_date, kind)
);

CREATE TABLE IF NOT EXISTS asset_info (
    symbol TEXT PRIMARY KEY,
    quote_type TEXT NOT NULL,
    name TEXT NOT NULL,
    fetched_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS runs (
    id INTEGER PRIMARY KEY,
    ts TEXT NOT NULL,
    kind TEXT NOT NULL,
    detail TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS agent_runs (
    id INTEGER PRIMARY KEY,
    ts TEXT NOT NULL,
    account_id TEXT NOT NULL,
    agent TEXT NOT NULL,
    mode TEXT NOT NULL,
    prompt_version TEXT,
    prompt_hash TEXT,
    packet_hash TEXT NOT NULL,
    packet_json TEXT NOT NULL,
    provider TEXT,
    model_requested TEXT,
    model_resolved TEXT,
    status TEXT NOT NULL,
    finish_reason TEXT,
    attempts INTEGER NOT NULL DEFAULT 0,
    tokens_in INTEGER,
    tokens_out INTEGER,
    elapsed_ms INTEGER,
    response_raw TEXT,
    decisions_json TEXT NOT NULL DEFAULT '[]',
    notes_json TEXT NOT NULL DEFAULT '[]',
    plan_id TEXT,
    error TEXT
);

CREATE TABLE IF NOT EXISTS gem_runs (
    run_id TEXT PRIMARY KEY,
    ts TEXT NOT NULL,
    asof TEXT NOT NULL,
    version TEXT NOT NULL,
    status TEXT NOT NULL,
    universe_json TEXT NOT NULL,
    n_ok INTEGER NOT NULL,
    n_pass INTEGER NOT NULL,
    top_json TEXT NOT NULL,
    errors_json TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS gem_cards (
    id INTEGER PRIMARY KEY,
    run_id TEXT NOT NULL,
    asof TEXT NOT NULL,
    symbol TEXT NOT NULL,
    cik INTEGER,
    passed INTEGER NOT NULL,
    score TEXT,
    rank INTEGER,
    reasons_json TEXT NOT NULL,
    card_json TEXT NOT NULL,
    data_hash TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_gem_cards_sym ON gem_cards(symbol, asof);

CREATE TABLE IF NOT EXISTS x_items (
    id INTEGER PRIMARY KEY,
    received_at TEXT NOT NULL,
    source TEXT NOT NULL,
    url TEXT,
    status_id TEXT,
    handle TEXT,
    posted_at TEXT,
    text TEXT NOT NULL,
    note TEXT NOT NULL DEFAULT '',
    links_json TEXT NOT NULL DEFAULT '[]',
    fetch_status TEXT NOT NULL,
    extractor TEXT NOT NULL,
    claims_json TEXT NOT NULL,
    item_status TEXT NOT NULL,
    tickers_json TEXT NOT NULL DEFAULT '[]',
    dedupe_key TEXT NOT NULL UNIQUE
);

CREATE INDEX IF NOT EXISTS ix_fills_pos ON fills(position_id);
CREATE INDEX IF NOT EXISTS ix_fills_acc ON fills(account_id, session_date);
CREATE INDEX IF NOT EXISTS ix_events_order ON order_events(order_id);
CREATE INDEX IF NOT EXISTS ix_orders_acc ON orders(account_id);
CREATE INDEX IF NOT EXISTS ix_stops_pos ON stops(position_id);

-- El stop nunca se baja (salvo el ajuste exacto por split, que exige el asiento del split).
CREATE TRIGGER IF NOT EXISTS t_stops_monotonic BEFORE INSERT ON stops
WHEN NEW.kind = 'RAISE' AND CAST(NEW.stop_price AS REAL) < (
    SELECT CAST(s.stop_price AS REAL) FROM stops s
    WHERE s.position_id = NEW.position_id ORDER BY s.id DESC LIMIT 1)
BEGIN SELECT RAISE(ABORT, 'el stop nunca se baja'); END;

CREATE TRIGGER IF NOT EXISTS t_stops_initial_once BEFORE INSERT ON stops
WHEN NEW.kind = 'INITIAL' AND EXISTS (SELECT 1 FROM stops WHERE position_id = NEW.position_id)
BEGIN SELECT RAISE(ABORT, 'la posición ya tiene stop inicial'); END;

CREATE TRIGGER IF NOT EXISTS t_stops_raise_needs_initial BEFORE INSERT ON stops
WHEN NEW.kind = 'RAISE' AND NOT EXISTS (SELECT 1 FROM stops WHERE position_id = NEW.position_id)
BEGIN SELECT RAISE(ABORT, 'RAISE sin stop previo'); END;

CREATE TRIGGER IF NOT EXISTS t_stops_split_needs_split BEFORE INSERT ON stops
WHEN NEW.kind = 'SPLIT_ADJUST' AND NOT EXISTS (
    SELECT 1 FROM fills f WHERE f.position_id = NEW.position_id AND f.side = 'SPLIT'
    AND f.session_date = NEW.session_date)
BEGIN SELECT RAISE(ABORT, 'SPLIT_ADJUST sin asiento de split'); END;
"""


def _append_only_triggers() -> str:
    out = []
    for t in LEDGER_TABLES:
        out.append(
            f"CREATE TRIGGER IF NOT EXISTS t_{t}_no_update BEFORE UPDATE ON {t} "
            f"BEGIN SELECT RAISE(ABORT, '{t} es append-only'); END;"
        )
        out.append(
            f"CREATE TRIGGER IF NOT EXISTS t_{t}_no_delete BEFORE DELETE ON {t} "
            f"BEGIN SELECT RAISE(ABORT, '{t} es append-only'); END;"
        )
    return "\n".join(out)


@dataclass
class Position:
    position_id: str
    account_id: str
    sleeve: str
    symbol: str
    shares: Decimal = ZERO
    cost: Decimal = ZERO  # costo remanente (promedio), incluye fees de compra
    realized: Decimal = ZERO
    opened: str = ""
    closed: str | None = None
    fills: list[dict] = field(default_factory=list)

    @property
    def is_open(self) -> bool:
        return self.shares > EPS

    @property
    def avg_cost(self) -> Decimal:
        return self.cost / self.shares if self.shares > EPS else ZERO


class Store:
    def __init__(self, path: str | Path):
        self.path = Path(path)
        if str(self.path) != ":memory:":
            self.path.parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(str(self.path), timeout=10, isolation_level=None)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA foreign_keys = ON")
        self.conn.execute("PRAGMA journal_mode = WAL")
        self.conn.executescript(SCHEMA)
        self.conn.executescript(_append_only_triggers())

    # ------------------------------------------------------------ transacciones
    def begin(self):
        self.conn.execute("BEGIN IMMEDIATE")

    def commit(self):
        self.conn.execute("COMMIT")

    def rollback(self):
        if self.conn.in_transaction:
            self.conn.execute("ROLLBACK")

    def q(self, sql: str, args=()) -> list[sqlite3.Row]:
        return self.conn.execute(sql, args).fetchall()

    def x(self, sql: str, args=()) -> int:
        cur = self.conn.execute(sql, args)
        return cur.lastrowid

    def close(self):
        self.conn.close()

    # ------------------------------------------------------------ precios
    def insert_bars(self, bars: list[Bar], source: str, fetched_at: str) -> int:
        n = 0
        for b in bars:
            cur = self.conn.execute(
                "INSERT OR IGNORE INTO price_bars VALUES (?,?,?,?,?,?,?,?,?)",
                (b.symbol, b.session_date.isoformat(), str(b.open), str(b.high), str(b.low),
                 str(b.close), str(b.volume), source, fetched_at),
            )
            n += cur.rowcount
        return n

    def insert_actions(self, actions: list[CorporateAction], source: str, fetched_at: str) -> int:
        n = 0
        for a in actions:
            cur = self.conn.execute(
                "INSERT OR IGNORE INTO price_actions VALUES (?,?,?,?,?,?)",
                (a.symbol, a.ex_date.isoformat(), a.kind, str(a.value), source, fetched_at),
            )
            n += cur.rowcount
        return n

    def bar(self, symbol: str, d: date) -> Bar | None:
        r = self.q("SELECT * FROM price_bars WHERE symbol=? AND session_date=?", (symbol, d.isoformat()))
        return _row_bar(r[0]) if r else None

    def last_bar_on_or_before(self, symbol: str, d: date) -> Bar | None:
        r = self.q(
            "SELECT * FROM price_bars WHERE symbol=? AND session_date<=? ORDER BY session_date DESC LIMIT 1",
            (symbol, d.isoformat()),
        )
        return _row_bar(r[0]) if r else None

    def bars_between(self, symbol: str, start: date, end: date) -> list[Bar]:
        rows = self.q(
            "SELECT * FROM price_bars WHERE symbol=? AND session_date BETWEEN ? AND ? ORDER BY session_date",
            (symbol, start.isoformat(), end.isoformat()),
        )
        return [_row_bar(r) for r in rows]

    def last_bar_date(self, symbol: str) -> date | None:
        r = self.q("SELECT MAX(session_date) m FROM price_bars WHERE symbol=?", (symbol,))
        return date.fromisoformat(r[0]["m"]) if r and r[0]["m"] else None

    def sessions(self, calendar_symbol: str, start: date, end: date) -> list[date]:
        rows = self.q(
            "SELECT session_date FROM price_bars WHERE symbol=? AND session_date BETWEEN ? AND ? ORDER BY 1",
            (calendar_symbol, start.isoformat(), end.isoformat()),
        )
        return [date.fromisoformat(r[0]) for r in rows]

    def actions_on(self, symbol: str, d: date) -> list[CorporateAction]:
        rows = self.q("SELECT * FROM price_actions WHERE symbol=? AND ex_date=?", (symbol, d.isoformat()))
        return [CorporateAction(r["symbol"], date.fromisoformat(r["ex_date"]), r["kind"], D(r["value"])) for r in rows]

    def asset_info(self, symbol: str):
        r = self.q("SELECT * FROM asset_info WHERE symbol=?", (symbol,))
        return r[0] if r else None

    # ------------------------------------------------------------ cuentas y flujos
    def account_ids(self) -> list[str]:
        return [r[0] for r in self.q("SELECT account_id FROM accounts ORDER BY account_id")]

    def account_row(self, account_id: str):
        r = self.q("SELECT * FROM accounts WHERE account_id=?", (account_id,))
        return r[0] if r else None

    def sleeve_cash(self, account_id: str, sleeve: str) -> Decimal:
        dep = sum((D(r[0]) for r in self.q(
            "SELECT amount FROM cash_flows WHERE account_id=? AND sleeve=?", (account_id, sleeve))), ZERO)
        inc = sum((D(r[0]) for r in self.q(
            "SELECT net FROM income WHERE account_id=? AND sleeve=?", (account_id, sleeve))), ZERO)
        buys = sum((D(r[0]) + D(r[1]) for r in self.q(
            "SELECT gross, fee FROM fills WHERE account_id=? AND sleeve=? AND side='BUY'", (account_id, sleeve))), ZERO)
        sells = sum((D(r[0]) - D(r[1]) for r in self.q(
            "SELECT gross, fee FROM fills WHERE account_id=? AND sleeve=? AND side='SELL'", (account_id, sleeve))), ZERO)
        return dep + inc - buys + sells

    def total_deposits(self, account_id: str, upto: date | None = None) -> Decimal:
        sql = "SELECT amount FROM cash_flows WHERE account_id=?"
        args: tuple = (account_id,)
        if upto:
            sql += " AND session_date<=?"
            args = (account_id, upto.isoformat())
        return sum((D(r[0]) for r in self.q(sql, args)), ZERO)

    def deposits(self, account_id: str) -> list[sqlite3.Row]:
        return self.q("SELECT * FROM cash_flows WHERE account_id=? ORDER BY session_date, id", (account_id,))

    def flows_on(self, account_id: str, d: date) -> Decimal:
        return sum((D(r[0]) for r in self.q(
            "SELECT amount FROM cash_flows WHERE account_id=? AND session_date=?", (account_id, d.isoformat()))), ZERO)

    def has_deposit_week(self, account_id: str, week_key: str) -> bool:
        return bool(self.q("SELECT 1 FROM cash_flows WHERE account_id=? AND week_key=?", (account_id, week_key)))

    # ------------------------------------------------------------ posiciones
    def positions(self, account_id: str) -> dict[str, Position]:
        rows = self.q("SELECT * FROM fills WHERE account_id=? ORDER BY id", (account_id,))
        out: dict[str, Position] = {}
        for r in rows:
            p = out.get(r["position_id"])
            if p is None:
                p = out[r["position_id"]] = Position(
                    r["position_id"], account_id, r["sleeve"], r["symbol"], opened=r["session_date"])
            sh = D(r["shares"])
            if r["side"] == "BUY":
                p.shares += sh
                p.cost += D(r["gross"]) + D(r["fee"])
            elif r["side"] == "SPLIT":
                # fill_rule = 'SPLIT:<ratio>'; shares guarda |delta| sólo como auditoría
                p.shares = p.shares * D(r["fill_rule"].split(":", 1)[1])
            else:
                avg = p.avg_cost
                p.realized += D(r["gross"]) - D(r["fee"]) - avg * sh
                p.cost -= avg * sh
                p.shares -= sh
                if p.shares <= EPS:
                    p.shares = ZERO
                    p.cost = ZERO
                    p.closed = r["session_date"]
            p.fills.append(dict(r))
        return out

    def open_positions(self, account_id: str) -> list[Position]:
        return [p for p in self.positions(account_id).values() if p.is_open]

    def open_position(self, account_id: str, sleeve: str, symbol: str) -> Position | None:
        for p in self.open_positions(account_id):
            if p.sleeve == sleeve and p.symbol == symbol:
                return p
        return None

    def next_position_id(self, account_id: str, sleeve: str, symbol: str) -> str:
        prefix = f"{account_id}:{sleeve}:{symbol}:"
        n = self.q("SELECT COUNT(DISTINCT position_id) FROM fills WHERE position_id LIKE ?", (prefix + "%",))[0][0]
        return f"{prefix}{n + 1}"

    def current_stop(self, position_id: str) -> Decimal | None:
        r = self.q("SELECT stop_price FROM stops WHERE position_id=? ORDER BY id DESC LIMIT 1", (position_id,))
        return D(r[0][0]) if r else None

    def current_targets(self, position_id: str) -> list[dict]:
        r = self.q("SELECT targets_json FROM targets WHERE position_id=? ORDER BY id DESC LIMIT 1", (position_id,))
        return json.loads(r[0][0]) if r else []

    def consumed_targets(self, position_id: str) -> set[str]:
        rows = self.q("SELECT fill_rule FROM fills WHERE position_id=? AND fill_rule LIKE 'TARGET%'", (position_id,))
        return {r[0].split("@", 1)[1] for r in rows}

    # ------------------------------------------------------------ órdenes
    def order_status(self, order_id: str) -> str:
        r = self.q(
            "SELECT status FROM order_events WHERE order_id=? AND status!='SPLIT_ADJUSTED' ORDER BY id DESC LIMIT 1",
            (order_id,))
        return r[0][0] if r else "UNKNOWN"

    def pending_orders(self, account_id: str) -> list[sqlite3.Row]:
        return self.q(
            "SELECT o.* FROM orders o WHERE o.account_id=? AND o.gate_result='ACCEPTED' AND ("
            "SELECT e.status FROM order_events e WHERE e.order_id=o.order_id AND e.status!='SPLIT_ADJUSTED' "
            "ORDER BY e.id DESC LIMIT 1)='PENDING' ORDER BY o.ts_decision, o.order_id", (account_id,))

    def split_factor(self, order_id: str) -> Decimal:
        f = Decimal(1)
        for r in self.q("SELECT detail FROM order_events WHERE order_id=? AND status='SPLIT_ADJUSTED'", (order_id,)):
            f *= D(json.loads(r[0])["ratio"])
        return f

    # ------------------------------------------------------------ nav
    def nav_row(self, account_id: str, d: date):
        r = self.q("SELECT * FROM nav_daily WHERE account_id=? AND session_date=?", (account_id, d.isoformat()))
        return r[0] if r else None

    def last_nav(self, account_id: str, before: date | None = None):
        if before:
            r = self.q("SELECT * FROM nav_daily WHERE account_id=? AND session_date<? ORDER BY session_date DESC LIMIT 1",
                       (account_id, before.isoformat()))
        else:
            r = self.q("SELECT * FROM nav_daily WHERE account_id=? ORDER BY session_date DESC LIMIT 1", (account_id,))
        return r[0] if r else None

    def nav_series(self, account_id: str) -> list[sqlite3.Row]:
        return self.q("SELECT * FROM nav_daily WHERE account_id=? ORDER BY session_date", (account_id,))

    def journal(self, account_id: str | None, ts: str, kind: str, text: str, refs: dict | None = None,
                session_date: date | None = None):
        self.x("INSERT INTO journal (account_id, ts, session_date, kind, text, refs_json) VALUES (?,?,?,?,?,?)",
               (account_id, ts, session_date.isoformat() if session_date else None, kind, text,
                json.dumps(refs or {}, default=str, sort_keys=True)))


def _row_bar(r) -> Bar:
    return Bar(r["symbol"], date.fromisoformat(r["session_date"]), D(r["open"]), D(r["high"]),
               D(r["low"]), D(r["close"]), D(r["volume"]))


def group_by(rows, key):
    out = defaultdict(list)
    for r in rows:
        out[r[key]].append(r)
    return out
