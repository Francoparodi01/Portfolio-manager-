"""Cliente mínimo de la SEC (data.sec.gov) con caché en disco.

- Requiere SEC_USER_AGENT con un contacto real ("Nombre email"); sin eso la SEC devuelve 403.
- Respeta el límite de 10 pedidos por segundo.
- Un 403/404/5xx se informa como fuente caída, nunca como "cero datos".
"""
from __future__ import annotations

import gzip
import json
import os
import time
import urllib.error
import urllib.request
from datetime import datetime, timedelta
from pathlib import Path
from typing import Protocol

TICKERS_URL = "https://www.sec.gov/files/company_tickers.json"
FACTS_URL = "https://data.sec.gov/api/xbrl/companyfacts/CIK{cik:010d}.json"
SUBMISSIONS_URL = "https://data.sec.gov/submissions/CIK{cik:010d}.json"


class SecUnavailable(RuntimeError):
    pass


class SecSource(Protocol):
    def ticker_map(self) -> dict[str, int]: ...

    def companyfacts(self, cik: int) -> dict: ...

    def submissions(self, cik: int) -> dict: ...


class HttpSecSource:
    def __init__(self, cache_dir: str | Path, user_agent_env: str = "SEC_USER_AGENT", max_age_days: int = 7):
        self.ua = (os.getenv(user_agent_env) or "").strip()
        self.cache = Path(cache_dir)
        self.cache.mkdir(parents=True, exist_ok=True)
        self.max_age = timedelta(days=max_age_days)
        self._last = 0.0

    def _get(self, url: str, cache_name: str) -> dict:
        path = self.cache / cache_name
        if path.exists() and datetime.now() - datetime.fromtimestamp(path.stat().st_mtime) < self.max_age:
            return json.loads(path.read_text(encoding="utf-8"))
        if not self.ua or "@" not in self.ua:
            raise SecUnavailable("NO_SEC_USER_AGENT: definir SEC_USER_AGENT='Nombre email@dominio'")
        wait = 0.12 - (time.monotonic() - self._last)
        if wait > 0:
            time.sleep(wait)
        req = urllib.request.Request(url, headers={"User-Agent": self.ua, "Accept-Encoding": "gzip"})
        try:
            with urllib.request.urlopen(req, timeout=60) as resp:
                raw = resp.read()
                if resp.headers.get("Content-Encoding") == "gzip":
                    raw = gzip.decompress(raw)
        except urllib.error.HTTPError as exc:
            raise SecUnavailable(f"HTTP {exc.code} {url.split('/')[-1]}") from None
        except Exception as exc:
            raise SecUnavailable(f"{type(exc).__name__}: {exc}"[:200]) from None
        finally:
            self._last = time.monotonic()
        data = json.loads(raw.decode("utf-8"))
        tmp = path.with_suffix(".tmp")
        tmp.write_text(json.dumps(data), encoding="utf-8")
        tmp.replace(path)
        return data

    def ticker_map(self) -> dict[str, int]:
        data = self._get(TICKERS_URL, "company_tickers.json")
        return {v["ticker"].upper(): int(v["cik_str"]) for v in data.values()}

    def companyfacts(self, cik: int) -> dict:
        return self._get(FACTS_URL.format(cik=cik), f"facts_{cik:010d}.json")

    def submissions(self, cik: int) -> dict:
        return self._get(SUBMISSIONS_URL.format(cik=cik), f"subm_{cik:010d}.json")


class FixtureSecSource:
    """Fuente en memoria para tests."""

    def __init__(self, tickers: dict[str, int], facts: dict[int, dict], subs: dict[int, dict] | None = None):
        self._t, self._f, self._s = tickers, facts, subs or {}

    def ticker_map(self):
        return dict(self._t)

    def companyfacts(self, cik):
        if cik not in self._f:
            raise SecUnavailable(f"HTTP 404 facts {cik}")
        return self._f[cik]

    def submissions(self, cik):
        return self._s.get(cik, {})
