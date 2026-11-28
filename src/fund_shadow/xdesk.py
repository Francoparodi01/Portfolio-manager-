"""Analista de X de costo cero: bandeja curada por Franco.

Flujo:
  1. Franco comparte un post (link de x.com, o el texto pegado) al bot, la CLI o la carpeta inbox.
  2. Se trae el texto con el oEmbed oficial de X (gratis, sin autenticación). Si falla, se usa el texto pegado.
  3. Un LLM gratuito extrae afirmaciones verificables (con tope diario). Si no hay cupo, extracción por cashtags.
  4. Cada afirmación se verifica con fuentes gratis:
       - SEC: ¿hay un filing oficial compatible (8-K 2.02, 4, etc.) alrededor de la fecha del post?
       - links: ¿cita una fuente primaria (sec.gov, comunicado oficial, sitio de inversores)?
       - precio/volumen: ¿el mercado ya reaccionó desde el post?
  5. Sólo lo corroborado por SEC o fuente primaria llega al paquete del PM. Rumores y opiniones
     quedan en el reporte, marcados, y no se usan para decidir.
No usa la API paga de X ni la sesión de Franco: no hay scraping ni credenciales.
"""
from __future__ import annotations

import hashlib
import json
import re
import urllib.parse
import urllib.request
from datetime import date, datetime, timedelta
from html.parser import HTMLParser
from pathlib import Path
from typing import Protocol

from .llm import HttpTransport, call_llm
from .models import NY, bar_is_final, iso
from .sec import SecSource, SecUnavailable

X_VERSION = "fund-shadow-x-v1"
EXTRACT_PROMPT_VERSION = "fund-shadow-x-extract-v1"
OEMBED_URL = "https://publish.x.com/oembed"
STATUS_RE = re.compile(r"https?://(?:www\.|mobile\.)?(?:x|twitter)\.com/([A-Za-z0-9_]{1,15})/status(?:es)?/(\d+)\S*", re.I)
CASHTAG_RE = re.compile(r"\$([A-Za-z]{1,5}(?:\.[A-Za-z])?)\b")
URL_RE = re.compile(r"https?://[^\s<>\"')]+")
SYMBOL_RE = re.compile(r"^[A-Z][A-Z0-9.\-]{0,9}$")
CLAIM_TYPES = {"EARNINGS", "GUIDANCE", "DEAL", "PRODUCT", "REGULATORY", "INSIDER", "ANALYST", "MACRO", "RUMOR",
               "OPINION", "OTHER"}
# qué filings de la SEC son compatibles con cada tipo de afirmación: forma -> ítems de 8-K aceptados (None = cualquiera)
SEC_MATCH = {
    "EARNINGS": {"8-K": {"2.02"}, "10-Q": None, "10-K": None, "6-K": None},
    "GUIDANCE": {"8-K": {"2.02", "7.01"}, "6-K": None},
    "DEAL": {"8-K": {"1.01", "2.01", "8.01"}, "425": None, "S-4": None, "SC TO-T": None, "DEFM14A": None},
    "INSIDER": {"4": None, "144": None},
    "REGULATORY": {"8-K": {"7.01", "8.01"}, "6-K": None},
    "PRODUCT": {"8-K": {"7.01", "8.01"}, "6-K": None},
}
RANK = ["CORROBORADO_SEC", "FUENTE_PRIMARIA_CITADA", "FUENTE_PERIODISTICA", "OPINION", "NO_VERIFICADO",
        "RUMOR_NO_VERIFICADO"]
USABLE = {"CORROBORADO_SEC", "FUENTE_PRIMARIA_CITADA"}

EXTRACT_PROMPT = """Extract the factual claims about listed companies (or macro) made in this social media post.
Use ONLY the post text. Do not add facts, prices or context that are not in the text.
Return ONE JSON object and nothing else:
{"claims":[{"tickers":["NVDA"],"type":"EARNINGS","statement":"...","cites_source":false}]}
type is one of: EARNINGS, GUIDANCE, DEAL, PRODUCT, REGULATORY, INSIDER, ANALYST, MACRO, RUMOR, OPINION, OTHER.
Use RUMOR when the post says it is unconfirmed / sources say / hearing that; OPINION for views or price targets.
tickers: US tickers explicitly mentioned or unambiguous company names. statement: Spanish (rioplatense), max 250 chars.
At most 5 claims. If there is nothing factual, return {"claims":[]}."""


# ---------------------------------------------------------------- oEmbed
class _OEmbedParser(HTMLParser):
    def __init__(self):
        super().__init__()
        self.in_p, self.text, self.links, self.anchors = False, [], [], []
        self._a = None

    def handle_starttag(self, tag, attrs):
        a = dict(attrs)
        if tag == "p":
            self.in_p = True
        elif tag == "br" and self.in_p:
            self.text.append("\n")
        elif tag == "a":
            self._a = {"href": a.get("href", ""), "text": "", "in_p": self.in_p}

    def handle_endtag(self, tag):
        if tag == "p":
            self.in_p = False
        elif tag == "a" and self._a is not None:
            (self.links if self._a["in_p"] else self.anchors).append(self._a)
            self._a = None

    def handle_data(self, data):
        if self.in_p:
            self.text.append(data)
        if self._a is not None:
            self._a["text"] += data


def parse_oembed(payload: dict) -> dict:
    p = _OEmbedParser()
    p.feed(payload.get("html", ""))
    posted = None
    for a in p.anchors:
        if "/status/" in a["href"]:
            try:
                posted = datetime.strptime(a["text"].strip(), "%B %d, %Y").date().isoformat()
            except ValueError:
                posted = None
    m = STATUS_RE.search(payload.get("url", ""))
    return {"text": "".join(p.text).strip(), "links": [a["href"] for a in p.links],
            "author": payload.get("author_name"), "handle": m.group(1) if m else None, "posted": posted}


class XFetcher(Protocol):
    def fetch(self, url: str) -> dict: ...


class OEmbedFetcher:
    def fetch(self, url: str) -> dict:
        q = urllib.parse.urlencode({"url": url, "omit_script": "1", "dnt": "true"})
        req = urllib.request.Request(f"{OEMBED_URL}?{q}", headers={"User-Agent": "Quantia-fund-shadow/1"})
        with urllib.request.urlopen(req, timeout=20) as r:
            return parse_oembed(json.loads(r.read().decode("utf-8")))


def resolve(url: str, enabled: bool = True) -> str:
    if not enabled or "t.co/" not in url:
        return url
    try:
        req = urllib.request.Request(url, method="HEAD", headers={"User-Agent": "Quantia-fund-shadow/1"})
        with urllib.request.urlopen(req, timeout=10) as r:
            return r.geturl()
    except Exception:
        return url


def classify_link(url: str, cfg) -> str:
    host = (urllib.parse.urlparse(url).hostname or "").lower()
    if host.endswith(("x.com", "twitter.com", "t.co", "pic.twitter.com")):
        return "X"
    if any(host == d or host.endswith("." + d) for d in cfg.x.primary_domains) or \
            any(host.startswith(p) for p in cfg.x.primary_host_prefixes):
        return "PRIMARY"
    if any(host == d or host.endswith("." + d) for d in cfg.x.press_domains):
        return "PRESS"
    return "OTHER"


# ---------------------------------------------------------------- extracción
def _llm_calls_today(store, now: datetime) -> int:
    day = now.astimezone(NY).date().isoformat()
    return store.q("SELECT COUNT(*) FROM agent_runs WHERE agent='x_extract' AND substr(ts,1,10)>=?", (day,))[0][0]


def regex_claims(text: str) -> list[dict]:
    tickers = sorted({t.upper() for t in CASHTAG_RE.findall(text)})
    if not tickers:
        return []
    kind = "RUMOR" if re.search(r"\b(rumor|rumou?r|unconfirmed|sources say|hearing|dicen que|se rumorea)\b", text, re.I) \
        else "OTHER"
    return [{"tickers": tickers, "type": kind, "statement": text[:250], "cites_source": False}]


def extract_claims(engine, text: str, now: datetime, transport=None) -> tuple[list[dict], str]:
    cfg, st = engine.cfg, engine.store
    if _llm_calls_today(st, now) >= cfg.x.max_llm_calls_per_day:
        return regex_claims(text), "regex:cupo_llm"
    msgs = [{"role": "system", "content": EXTRACT_PROMPT}, {"role": "user", "content": text[:4000]}]
    res = call_llm(transport or HttpTransport(), msgs, cfg.pm.llm)
    status, claims = res.status, None
    if res.status == "VALID":
        try:
            raw = res.content.strip()
            data = json.loads(raw[raw.find("{"):raw.rfind("}") + 1])
            claims = []
            for c in (data.get("claims") or [])[:5]:
                tks = [t.strip().upper().lstrip("$") for t in c.get("tickers", []) if isinstance(t, str)]
                tks = [t for t in tks if SYMBOL_RE.match(t)]
                typ = str(c.get("type", "OTHER")).upper()
                claims.append({"tickers": tks, "type": typ if typ in CLAIM_TYPES else "OTHER",
                               "statement": str(c.get("statement", ""))[:300],
                               "cites_source": bool(c.get("cites_source", False))})
        except Exception:
            status, claims = "INVALID_JSON", None
    st.x("INSERT INTO agent_runs (ts, account_id, agent, mode, prompt_version, prompt_hash, packet_hash, packet_json, "
         "provider, model_requested, model_resolved, status, finish_reason, attempts, tokens_in, tokens_out, elapsed_ms, "
         "response_raw, decisions_json, notes_json, plan_id, error) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
         (iso(now), "-", "x_extract", "llm", EXTRACT_PROMPT_VERSION,
          hashlib.sha256(EXTRACT_PROMPT.encode()).hexdigest(), hashlib.sha256(text.encode()).hexdigest(),
          json.dumps({"text": text[:4000]}, ensure_ascii=False), cfg.pm.llm.provider, cfg.pm.llm.model,
          res.model_resolved, status, res.finish_reason, res.attempts, res.tokens_in, res.tokens_out, res.elapsed_ms,
          (res.content or "")[:8000], json.dumps(claims or [], ensure_ascii=False), "[]", None, res.error))
    if claims is None:
        return regex_claims(text), f"regex:{status}"
    if not claims and CASHTAG_RE.search(text):
        return regex_claims(text), "regex:llm_vacio"
    return claims, "llm"


# ---------------------------------------------------------------- verificación
def _sec_matches(sub: dict, cik: int, kind: str, posted: date, cfg) -> list[dict]:
    rules = SEC_MATCH.get(kind)
    if not rules:
        return []
    r = (sub.get("filings") or {}).get("recent") or {}
    forms, dates = r.get("form", []), r.get("filingDate", [])
    out = []
    lo = posted - timedelta(days=cfg.x.sec_window_before_days)
    hi = posted + timedelta(days=cfg.x.sec_window_after_days)
    for i, form in enumerate(forms):
        if form not in rules:
            continue
        d = date.fromisoformat(dates[i])
        if not lo <= d <= hi:
            continue
        items = {x.strip() for x in (r.get("items", [""] * len(forms))[i] or "").split(",") if x.strip()}
        if rules[form] is not None and not (items & rules[form]):
            continue
        acc = r.get("accessionNumber", [""] * len(forms))[i]
        doc = r.get("primaryDocument", [""] * len(forms))[i]
        out.append({"form": form, "filed": dates[i], "items": sorted(items),
                    "url": f"https://www.sec.gov/Archives/edgar/data/{cik}/{acc.replace('-', '')}/{doc}"})
    return out[:3]


def _reaction(engine, symbol: str, posted: date, now: datetime) -> dict | None:
    st = engine.store
    bars = [b for b in st.bars_between(symbol, posted - timedelta(days=45), now.astimezone(NY).date())
            if bar_is_final(b.session_date, now)]
    before = [b for b in bars if b.session_date < posted]
    after = [b for b in bars if b.session_date >= posted]
    if not before or not after:
        return None
    vol_base = [b.volume for b in before[-20:] if b.volume > 0]
    day = after[0]
    out = {"ret_since_post": float(after[-1].close / before[-1].close - 1), "sessions_since": len(after)}
    if vol_base:
        out["volume_ratio_post_day"] = float(day.volume / (sum(vol_base) / len(vol_base)))
    return out


def verify(engine, claim: dict, links: list[dict], posted: date, now: datetime, sec: SecSource | None,
           tmap: dict | None) -> dict:
    evid, status = [], "NO_VERIFICADO"
    kinds = {lk["kind"] for lk in links}
    if claim["type"] in ("OPINION", "ANALYST"):
        status = "OPINION"
    elif "PRIMARY" in kinds:
        status = "FUENTE_PRIMARIA_CITADA"
        evid += [{"source": "link", "url": lk["url"]} for lk in links if lk["kind"] == "PRIMARY"]
    reactions = {}
    for t in claim["tickers"]:
        if tmap is not None and t not in tmap:
            evid.append({"source": "sec", "note": f"{t} no figura en el registro de la SEC"})
            continue
        if sec is not None and tmap is not None and claim["type"] in SEC_MATCH:
            try:
                m = _sec_matches(sec.submissions(tmap[t]) or {}, tmap[t], claim["type"], posted, engine.cfg)
            except SecUnavailable as exc:
                m = []
                evid.append({"source": "sec", "note": f"SEC no disponible: {exc}"})
            if m:
                status = "CORROBORADO_SEC"
                evid += [{"source": "sec", "ticker": t, **x} for x in m]
        try:
            engine.sync([t], now.astimezone(NY).date(), lookback_days=60)
            rx = _reaction(engine, t, posted, now)
        except Exception:
            rx = None
        if rx:
            reactions[t] = rx
    if status == "NO_VERIFICADO":
        if "PRESS" in kinds:
            status = "FUENTE_PERIODISTICA"
            evid += [{"source": "link", "url": lk["url"]} for lk in links if lk["kind"] == "PRESS"]
        elif claim["type"] == "RUMOR":
            status = "RUMOR_NO_VERIFICADO"
    if sec is None:
        evid.append({"source": "sec", "note": "verificación SEC no disponible en esta corrida"})
    return {**claim, "status": status, "evidence": evid, "reaction": reactions}


# ---------------------------------------------------------------- ingreso
def ingest(engine, raw: str, source: str = "cli", sec: SecSource | None = None, fetcher: XFetcher | None = None,
           transport=None, now: datetime | None = None) -> dict:
    now = now or engine.clock()
    cfg, st = engine.cfg, engine.store
    raw = (raw or "").strip()
    if not raw:
        return {"status": "VACIO"}
    m = STATUS_RE.search(raw)
    url = status_id = handle = None
    note, posted, fetch_status, oe_links = "", now.astimezone(NY).date().isoformat(), "PASTED", []
    if m:
        url, handle, status_id = m.group(0), m.group(1), m.group(2)
        note = (raw[:m.start()] + raw[m.end():]).strip()
        key = f"x:{status_id}"
        if st.q("SELECT 1 FROM x_items WHERE dedupe_key=?", (key,)):
            return {"status": "DUPLICADO", "status_id": status_id}
        try:
            data = (fetcher or OEmbedFetcher()).fetch(url)
            text, oe_links = data["text"], data["links"]
            handle = data.get("handle") or handle
            posted = data.get("posted") or posted
            fetch_status = "OEMBED_OK"
        except Exception as exc:
            if not note:
                return {"status": "SIN_TEXTO", "error": f"{type(exc).__name__}", "hint":
                        "No pude leer el post (privado, borrado u oEmbed caído). Mandá el link con el texto pegado."}
            text, fetch_status = note, f"OEMBED_FALLO:{type(exc).__name__}"
            note = ""
    else:
        text = raw
        key = "t:" + hashlib.sha256(text.encode()).hexdigest()[:24]
        if st.q("SELECT 1 FROM x_items WHERE dedupe_key=?", (key,)):
            return {"status": "DUPLICADO"}
    links = []
    for u in dict.fromkeys(oe_links + URL_RE.findall(text) + URL_RE.findall(note)):
        if STATUS_RE.match(u):
            continue
        r = resolve(u, cfg.x.resolve_links)
        links.append({"url": r, "kind": classify_link(r, cfg)})
    claims, extractor = extract_claims(engine, text, now, transport)
    tmap = None
    if sec is not None:
        try:
            tmap = sec.ticker_map()
        except SecUnavailable:
            tmap, sec = None, None
    posted_d = date.fromisoformat(posted)
    verified = [verify(engine, c, links, posted_d, now, sec, tmap) for c in claims]
    item_status = min((c["status"] for c in verified), key=RANK.index) if verified else "SIN_AFIRMACIONES"
    tickers = sorted({t for c in verified for t in c["tickers"]})
    st.x("INSERT INTO x_items (received_at, source, url, status_id, handle, posted_at, text, note, links_json, "
         "fetch_status, extractor, claims_json, item_status, tickers_json, dedupe_key) "
         "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
         (iso(now), source, url, status_id, handle, posted, text, note, json.dumps(links), fetch_status, extractor,
          json.dumps(verified, ensure_ascii=False, default=str), item_status, json.dumps(tickers), key))
    return {"status": "OK", "item_status": item_status, "handle": handle, "posted": posted, "tickers": tickers,
            "claims": [{"tickers": c["tickers"], "type": c["type"], "status": c["status"],
                        "statement": c["statement"]} for c in verified], "extractor": extractor,
            "fetch": fetch_status}


def format_ingest(r: dict) -> str:
    if r["status"] != "OK":
        return f"X: {r['status']}" + (f" — {r['hint']}" if r.get("hint") else "")
    head = f"X · @{r['handle'] or '?'} · {r['posted']} · {r['item_status']}"
    lines = [head] + [f"- {', '.join(c['tickers']) or '—'} [{c['type']}] {c['status']}: {c['statement'][:160]}"
                      for c in r["claims"]]
    if r["item_status"] not in USABLE:
        lines.append("No llega al PM: falta corroboración oficial.")
    return "\n".join(lines)


def process_inbox(engine, sec=None, fetcher=None, transport=None) -> list[dict]:
    """Procesa output/fund-shadow/x-inbox/*.txt (un post o link por línea) y los renombra a .done."""
    inbox = Path(engine.cfg.x.inbox_dir)
    if not inbox.is_absolute():
        inbox = Path(engine.cfg.db_path).parent / inbox.name
    inbox.mkdir(parents=True, exist_ok=True)
    out = []
    for f in sorted(inbox.glob("*.txt")):
        for line in f.read_text(encoding="utf-8-sig").splitlines():
            if line.strip():
                out.append(ingest(engine, line, "inbox", sec, fetcher, transport))
        f.rename(f.with_suffix(".done"))
    return out


# ---------------------------------------------------------------- lectura para el PM y el reporte
def news_for(store, symbol: str, now: datetime, window_days: int, limit: int = 3) -> list[dict]:
    since = (now.astimezone(NY).date() - timedelta(days=window_days)).isoformat()
    rows = store.q("SELECT * FROM x_items WHERE posted_at>=? AND posted_at<=? ORDER BY posted_at DESC, id DESC",
                   (since, now.astimezone(NY).date().isoformat()))
    out = []
    for r in rows:
        if symbol not in json.loads(r["tickers_json"]):
            continue
        for c in json.loads(r["claims_json"]):
            if symbol in c["tickers"] and c["status"] in USABLE:
                out.append({"posted": r["posted_at"], "handle": r["handle"], "type": c["type"],
                            "status": c["status"], "statement": c["statement"],
                            "evidence": [e.get("url") for e in c["evidence"] if e.get("url")][:2]})
    return out[:limit]


def weekly_section(store, d0: str, d1: str) -> list[str]:
    rows = store.q("SELECT * FROM x_items WHERE substr(received_at,1,10) BETWEEN ? AND ? ORDER BY id", (d0, d1))
    if not rows:
        return ["## X y noticias", "", "No se cargaron posts esta semana.", ""]
    counts: dict[str, int] = {}
    for r in rows:
        counts[r["item_status"]] = counts.get(r["item_status"], 0) + 1
    L = ["## X y noticias", "", f"{len(rows)} posts cargados · " +
         " · ".join(f"{k} {v}" for k, v in sorted(counts.items(), key=lambda z: RANK.index(z[0])
                                                    if z[0] in RANK else 99)), ""]
    used = [r for r in rows if r["item_status"] in USABLE]
    if used:
        L.append("**Corroborado (llega al PM):**")
        for r in used:
            for c in json.loads(r["claims_json"]):
                if c["status"] in USABLE:
                    L.append(f"- {', '.join(c['tickers'])} · {c['type']} · {c['status']} · @{r['handle'] or '?'}: "
                             f"{c['statement'][:200]}")
    rum = [r for r in rows if r["item_status"] in ("RUMOR_NO_VERIFICADO", "NO_VERIFICADO", "FUENTE_PERIODISTICA")]
    if rum:
        L += ["", "**Sin corroborar (no se usa para decidir):**"]
        for r in rum[:8]:
            L.append(f"- {', '.join(json.loads(r['tickers_json'])) or '—'} · {r['item_status']} · "
                     f"@{r['handle'] or '?'}: {r['text'][:160]}")
    L.append("")
    return L
