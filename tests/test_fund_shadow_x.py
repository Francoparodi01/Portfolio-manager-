"""Analista de X de costo cero: oEmbed, extracción, verificación (SEC / fuente primaria) e integración. Sin red."""
from __future__ import annotations

import json
from datetime import date, datetime, timedelta

from src.fund_shadow.config import FundConfig
from src.fund_shadow.cronista import weekly_report
from src.fund_shadow.engine import FundEngine
from src.fund_shadow.models import NY, AssetInfo, Bar, D
from src.fund_shadow.pm import build_packet
from src.fund_shadow.prices import StaticPriceProvider
from src.fund_shadow.sec import FixtureSecSource
from src.fund_shadow.store import Store
from src.fund_shadow.xdesk import ingest, parse_oembed, process_inbox

NOW = datetime(2026, 12, 2, 18, 30, tzinfo=NY)
URL = "https://x.com/analista/status/1860000000000000001"


def oembed_payload(text, date_txt="November 30, 2026", status=URL):
    return {"url": status, "author_name": "Analista",
            "html": f'<blockquote class="twitter-tweet"><p lang="en" dir="ltr">{text}</p>&mdash; Analista '
                    f'(@analista) <a href="{status}?ref_src=twsrc%5Etfw">{date_txt}</a></blockquote>'}


class Fetcher:
    def __init__(self, payloads: dict | None = None, fail=False):
        self.payloads, self.fail, self.calls = payloads or {}, fail, 0

    def fetch(self, url):
        self.calls += 1
        if self.fail:
            raise TimeoutError("oembed caído")
        return parse_oembed(self.payloads[url.split("?")[0]])


class LLM:
    def __init__(self, claims=None, finish="stop"):
        self.claims, self.finish, self.calls = claims or [], finish, 0

    def complete(self, messages, cfg):
        self.calls += 1
        return {"content": json.dumps({"claims": self.claims}), "finish_reason": self.finish, "model": cfg.model,
                "tokens_in": 300, "tokens_out": 80, "raw": {}}


def bars(symbol, n=60, vol_spike_on=None):
    out, d = [], date(2026, 12, 2)
    days = []
    while len(days) < n:
        if d.weekday() < 5:
            days.append(d)
        d -= timedelta(days=1)
    for i, dd in enumerate(reversed(days)):
        c = 100 + i * 0.5
        v = 5_000_000 if dd == vol_spike_on else 1_000_000
        out.append(Bar(symbol, dd, D(c - 0.3), D(c + 1), D(c - 1), D(c), D(v)))
    return out


SUBS = {1045810: {"filings": {"recent": {
    "form": ["8-K", "4", "10-Q"], "filingDate": ["2026-11-30", "2026-11-20", "2026-08-27"],
    "accessionNumber": ["0001045810-26-000111", "0001045810-26-000100", "0001045810-26-000050"],
    "primaryDocument": ["nvda8k.htm", "form4.xml", "nvda10q.htm"], "items": ["2.02,9.01", "", ""]}}}}


def build(tmp_path, **x_over):
    cfg = FundConfig.model_validate({
        "db_path": str(tmp_path / "output" / "fs.sqlite3"), "start_date": "2026-11-30",
        "accounts": [{"account_id": "BENCH_SPY", "core_pct": "100"}, {"account_id": "AGENTS_100", "core_pct": "0"}],
        "pm": {"universe": ["NVDA", "AMD"], "assignments": {"AGENTS_100": "llm"}},
        "x": {"resolve_links": False, **x_over},
    })
    prov = StaticPriceProvider({"SPY": bars("SPY"), "NVDA": bars("NVDA", vol_spike_on=date(2026, 11, 30)),
                                "AMD": bars("AMD")}, {}, {s: AssetInfo(s, "EQUITY", s) for s in ("NVDA", "AMD")})
    eng = FundEngine(cfg, Store(cfg.db_path), prov, lambda: NOW)
    eng.init_accounts()
    sec = FixtureSecSource({"NVDA": 1045810, "AMD": 2488}, {}, SUBS)
    return eng, sec


def test_parse_oembed_extracts_text_links_and_date():
    p = parse_oembed(oembed_payload('Resultados de $NVDA <a href="https://t.co/abc">t.co/abc</a>'))
    assert p["text"].startswith("Resultados de $NVDA") and p["links"] == ["https://t.co/abc"]
    assert p["handle"] == "analista" and p["posted"] == "2026-11-30"


def test_earnings_claim_corroborated_by_sec_reaches_pm(tmp_path):
    eng, sec = build(tmp_path)
    llm = LLM([{"tickers": ["NVDA"], "type": "EARNINGS", "statement": "NVIDIA superó ventas esperadas"}])
    r = ingest(eng, URL, "telegram", sec, Fetcher({URL: oembed_payload("NVDA beat on revenue $NVDA")}), llm)
    assert r["status"] == "OK" and r["item_status"] == "CORROBORADO_SEC" and r["fetch"] == "OEMBED_OK"
    claim = json.loads(eng.store.q("SELECT claims_json FROM x_items")[0][0])[0]
    ev = [e for e in claim["evidence"] if e.get("form") == "8-K"][0]
    assert ev["items"] == ["2.02", "9.01"] and ev["url"].endswith("/000104581026000111/nvda8k.htm")
    assert claim["reaction"]["NVDA"]["volume_ratio_post_day"] > 4
    eng.sync(["NVDA", "AMD", "SPY"])
    pk = build_packet(eng, "AGENTS_100", NOW)
    nv = [c for c in pk["candidates"] if c["symbol"] == "NVDA"][0]
    assert nv["news"][0]["status"] == "CORROBORADO_SEC" and "news" not in [c for c in pk["candidates"]
                                                                            if c["symbol"] == "AMD"][0]


def test_rumor_without_corroboration_does_not_reach_pm(tmp_path):
    eng, sec = build(tmp_path)
    llm = LLM([{"tickers": ["AMD"], "type": "RUMOR", "statement": "se rumorea una compra"}])
    url = "https://x.com/rumores/status/1860000000000000002"
    r = ingest(eng, url, "cli", sec, Fetcher({url: oembed_payload("Hearing $AMD might buy X", status=url)}), llm)
    assert r["item_status"] == "RUMOR_NO_VERIFICADO"
    eng.sync(["NVDA", "AMD", "SPY"])
    assert all("news" not in c for c in build_packet(eng, "AGENTS_100", NOW)["candidates"])


def test_primary_and_press_links(tmp_path):
    eng, sec = build(tmp_path)
    llm = LLM([{"tickers": ["AMD"], "type": "PRODUCT", "statement": "lanza un chip"}])
    r = ingest(eng, "AMD lanza chip https://www.businesswire.com/news/home/2026/amd", "cli", sec, None, llm)
    assert r["item_status"] == "FUENTE_PRIMARIA_CITADA"
    r2 = ingest(eng, "AMD lanza otro chip https://www.reuters.com/tech/amd", "cli", sec, None, llm)
    assert r2["item_status"] == "FUENTE_PERIODISTICA"


def test_opinion_and_unknown_ticker(tmp_path):
    eng, sec = build(tmp_path)
    llm = LLM([{"tickers": ["NVDA"], "type": "OPINION", "statement": "va a 300"},
               {"tickers": ["ZZZZ"], "type": "DEAL", "statement": "fusión"}])
    r = ingest(eng, "NVDA a 300 y ZZZZ se fusiona", "cli", sec, None, llm)
    statuses = {c["tickers"][0]: c["status"] for c in r["claims"]}
    assert statuses == {"NVDA": "OPINION", "ZZZZ": "NO_VERIFICADO"}
    claim = [c for c in json.loads(eng.store.q("SELECT claims_json FROM x_items")[0][0]) if c["tickers"] == ["ZZZZ"]][0]
    assert any("no figura" in e.get("note", "") for e in claim["evidence"])


def test_dedupe_and_oembed_failure(tmp_path):
    eng, sec = build(tmp_path)
    f = Fetcher({URL: oembed_payload("$NVDA algo")})
    ingest(eng, URL, "cli", sec, f, LLM())
    assert ingest(eng, URL, "cli", sec, f, LLM())["status"] == "DUPLICADO" and f.calls == 1
    url = "https://x.com/otro/status/1860000000000000003"
    r = ingest(eng, url, "cli", sec, Fetcher(fail=True), LLM())
    assert r["status"] == "SIN_TEXTO" and "texto pegado" in r["hint"]
    r = ingest(eng, f"{url} $AMD anunció recompra", "cli", sec, Fetcher(fail=True), LLM())
    assert r["status"] == "OK" and r["fetch"].startswith("OEMBED_FALLO") and r["tickers"] == ["AMD"]


def test_llm_cap_and_truncation_fall_back_to_cashtags(tmp_path):
    eng, sec = build(tmp_path, max_llm_calls_per_day=0)
    llm = LLM([{"tickers": ["NVDA"], "type": "EARNINGS", "statement": "x"}])
    r = ingest(eng, "Dicen que $NVDA cierra un acuerdo", "cli", sec, None, llm)
    assert llm.calls == 0 and r["extractor"] == "regex:cupo_llm" and r["claims"][0]["type"] == "RUMOR"
    eng2, sec2 = build(tmp_path / "b")
    r2 = ingest(eng2, "$AMD guía arriba", "cli", sec2, None, LLM([{"tickers": ["AMD"], "type": "GUIDANCE",
                                                                    "statement": "x"}], finish="length"))
    assert r2["extractor"] == "regex:INVALID_TRUNCATED"
    assert eng2.store.q("SELECT status FROM agent_runs WHERE agent='x_extract'")[0][0] == "INVALID_TRUNCATED"


def test_sec_unavailable_still_records_without_sec(tmp_path):
    eng, _ = build(tmp_path)

    class Down(FixtureSecSource):
        def ticker_map(self):
            from src.fund_shadow.sec import SecUnavailable
            raise SecUnavailable("HTTP 403")

    r = ingest(eng, "$NVDA resultados", "cli", Down({}, {}), None,
               LLM([{"tickers": ["NVDA"], "type": "EARNINGS", "statement": "x"}]))
    assert r["item_status"] == "NO_VERIFICADO"


def test_inbox_and_weekly_report(tmp_path):
    eng, sec = build(tmp_path)
    inbox = tmp_path / "output" / "x-inbox"
    inbox.mkdir(parents=True)
    (inbox / "lote.txt").write_text(f"{URL}\n\n$AMD rumor de compra\n", encoding="utf-8")
    class ByText(LLM):
        def complete(self, messages, cfg):
            if "AMD" in messages[1]["content"]:
                self.claims = [{"tickers": ["AMD"], "type": "RUMOR", "statement": "rumor de compra"}]
            else:
                self.claims = [{"tickers": ["NVDA"], "type": "EARNINGS", "statement": "superó"}]
            return super().complete(messages, cfg)

    res = process_inbox(eng, sec, Fetcher({URL: oembed_payload("$NVDA beat")}), ByText())
    assert len(res) == 2 and (inbox / "lote.done").exists() and not (inbox / "lote.txt").exists()
    eng.store.x("INSERT INTO nav_daily VALUES ('AGENTS_100','2026-12-02','100','100','0','0','100','0','1','[]')")
    md = weekly_report(eng.store, eng.cfg)
    assert "## X y noticias" in md and "Corroborado (llega al PM)" in md and "Sin corroborar" in md
