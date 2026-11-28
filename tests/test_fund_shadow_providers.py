"""Proveedores de precios, jobs con flags y CLI de punta a punta (sin red)."""
from __future__ import annotations

import json
import os
import subprocess
import sys
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path

import pytest

from src.fund_shadow import jobs
from src.fund_shadow.models import D
from src.fund_shadow.prices import YFinanceProvider

pd = pytest.importorskip("pandas")
ROOT = Path(__file__).resolve().parents[1]


class _FakeTicker:
    def __init__(self, df):
        self._df = df
        self.fast_info = {"last_price": 101.25}
        self.info = {"quoteType": "ETF", "longName": "SPDR S&P 500 ETF Trust"}

    def history(self, **kw):
        return self._df


def _df():
    idx = pd.DatetimeIndex(["2026-11-30", "2026-12-01", "2026-12-02"]).tz_localize("America/New_York")
    return pd.DataFrame({
        "Open": [100.0, 101.0, float("nan")], "High": [101.0, 102.0, 1.0], "Low": [99.0, 100.5, 1.0],
        "Close": [100.5, 101.5, 1.0], "Adj Close": [100.4, 101.4, 1.0], "Volume": [10, 20, 0],
        "Dividends": [0.0, 1.85, 0.0], "Stock Splits": [0.0, 0.0, 4.0],
    }, index=idx)


def test_yfinance_provider_parsing(monkeypatch):
    p = YFinanceProvider()
    monkeypatch.setattr(p, "_ticker", lambda s: _FakeTicker(_df()))
    bars = p.bars("SPY", date(2026, 11, 30), date(2026, 12, 2))
    assert [b.session_date for b in bars] == [date(2026, 11, 30), date(2026, 12, 1)]  # NaN descartada
    assert bars[1].open == Decimal("101.0") and bars[1].close == Decimal("101.5")
    acts = p.actions("SPY", date(2026, 11, 30), date(2026, 12, 2))
    assert [(a.kind, a.value) for a in acts] == [("DIVIDEND", D("1.85")), ("SPLIT", D("4.0"))]
    assert p.last_price("SPY")[0] == D("101.25")
    assert p.asset_info("SPY").quote_type == "ETF"


def test_jobs_are_off_by_default(monkeypatch):
    monkeypatch.delenv("FUND_SHADOW_ENABLED", raising=False)
    assert jobs.enabled() is False
    assert jobs.daily_job() is None and jobs.vigia_job() is None and jobs.weekly_report_job() is None


def _write_csv(folder: Path, symbol: str, rows: list[tuple]):
    folder.mkdir(parents=True, exist_ok=True)
    with (folder / f"{symbol}.csv").open("w") as fh:
        fh.write("date,open,high,low,close,volume,dividend,split\n")
        for r in rows:
            fh.write(",".join(str(x) for x in r) + "\n")


def test_cli_end_to_end(tmp_path):
    prices = tmp_path / "prices"
    days = [date(2026, 11, 16) + timedelta(days=i) for i in range(30)]
    days = [d for d in days if d.weekday() < 5]
    _write_csv(prices, "SPY", [(d.isoformat(), 100, 101, 99, 100, 1, 0, 0) for d in days])
    _write_csv(prices, "NVDA", [(d.isoformat(), 100, 102, 98, 100, 1, 0, 0) for d in days])
    (prices / "info.json").write_text(json.dumps({"SPY": {"quote_type": "ETF", "name": "SPDR"},
                                                  "NVDA": {"quote_type": "EQUITY", "name": "NVIDIA"}}))
    cfg = json.loads((ROOT / "config/fund_shadow.json").read_text())
    cfg["db_path"] = str(tmp_path / "output" / "fs.sqlite3")
    cfg_path = tmp_path / "cfg.json"
    cfg_path.write_text(json.dumps(cfg))
    plan = {"schema_version": "fund-shadow-plan-v1", "plan_id": "2026-W49-pm", "account_id": "AGENTS_100",
            "created_at": "2026-11-30T18:10:00-05:00", "source_agent": "pm_stub", "summary": "prueba",
            "actions": [{"type": "BUY", "symbol": "NVDA", "stop_price": 92, "reason": "prueba CLI",
                         "targets": [{"price": 130, "sell_pct": 100}]}]}
    plan_path = tmp_path / "plan.json"
    plan_path.write_text(json.dumps(plan))

    def cli(*args, now):
        r = subprocess.run([sys.executable, str(ROOT / "scripts/run_fund_shadow.py"), "--config", str(cfg_path),
                            "--prices-csv", str(prices), "--now", now, *args],
                           capture_output=True, text=True, cwd=ROOT, env={**os.environ, "PYTHONPATH": str(ROOT)})
        assert r.returncode == 0, r.stderr + r.stdout
        return r.stdout

    cli("run", now="2026-11-30T18:00:00-05:00")
    out = cli("plan", str(plan_path), now="2026-11-30T18:15:00-05:00")
    assert '"status": "APPLIED"' in out
    cli("run", now="2026-12-04T18:00:00-05:00")
    rep = cli("report", "--print", now="2026-12-04T18:30:00-05:00")
    assert "CARTERA FICTICIA" in rep and "NVDA" in rep
    st = cli("status", now="2026-12-04T18:30:00-05:00")
    assert "AGENTS_100" in st and "BENCH_SPY" in st


def test_example_plan_matches_schema():
    from src.fund_shadow.models import PlanV1
    p = PlanV1.model_validate(json.loads((ROOT / "docs/fund-shadow-plan.example.json").read_text()))
    assert [a.type for a in p.actions] == ["BUY", "BUY", "RAISE_STOP", "SELL"] and p.watchlist[0].symbol == "AVGO"
