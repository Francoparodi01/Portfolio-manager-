"""Configuración validada del fondo sombra."""
from __future__ import annotations

import hashlib
import json
from datetime import date
from decimal import Decimal
from pathlib import Path

from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

# Apalancados e inversos conocidos. Se bloquean salvo que estén en allowed_exceptions.
DEFAULT_BLOCKED = [
    "SH", "PSQ", "DOG", "RWM", "SDS", "QID", "DXD", "TWM", "SPXU", "SQQQ", "SDOW", "TZA",
    "SPXS", "SOXS", "TECS", "FAZ", "LABD", "YANG", "ERY", "DRIP", "DUST", "JDST", "UVXY",
    "SVXY", "VXX", "UVIX", "SVIX", "SSO", "QLD", "DDM", "UWM", "UPRO", "TQQQ", "UDOW",
    "TNA", "SPXL", "SOXL", "TECL", "FAS", "LABU", "YINN", "ERX", "GUSH", "NUGT", "JNUG",
    "NVDL", "NVDU", "TSLL", "TSLQ", "CONL", "MSTU", "MSTX", "BITX", "FNGU", "FNGD", "BULZ",
    "BERZ", "USD", "SSG", "ROM", "REW", "TMF", "TMV", "TBT", "UBT", "SCO", "UCO", "BOIL",
    "KOLD", "AGQ", "ZSL", "UGL", "GLL",
]


class AccountConfig(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    account_id: str = Field(pattern=r"^[A-Z][A-Z0-9_]{1,31}$")
    core_pct: Decimal = Field(ge=0, le=100)
    description: str = ""


DEFAULT_UNIVERSE = [
    "NVDA", "AMD", "AVGO", "TSM", "MU", "ASML", "AMAT", "LRCX", "ANET", "VRT", "ETN", "GEV",
    "CEG", "VST", "NRG", "CCJ", "MSFT", "GOOGL", "AMZN", "META", "ORCL", "DELL",
]


class LLMConfig(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    provider: Literal["openrouter", "ollama"] = "openrouter"
    model: str = "nvidia/nemotron-3.5-super-vl:free"
    base_url: str | None = None
    api_key_env: str = "OPENROUTER_API_KEY"
    max_tokens: int = Field(default=16384, ge=256, le=65536)
    timeout_s: int = Field(default=240, ge=10, le=3600)
    reasoning: dict | None = Field(default_factory=lambda: {"effort": "low"})
    allow_paid: bool = False
    max_attempts: int = Field(default=2, ge=1, le=4)

    @model_validator(mode="after")
    def _free_only(self) -> "LLMConfig":
        if self.provider == "openrouter" and not self.allow_paid and not self.model.endswith(":free"):
            raise ValueError("OpenRouter: sólo modelos ':free' salvo allow_paid=true")
        return self


class TargetR(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    r: Decimal = Field(gt=0)
    sell_pct: Decimal = Field(gt=0, le=100)


class PMOverride(BaseModel):
    """Parámetros propios de una cuenta (p. ej. una variante probada hacia adelante). Lo no puesto hereda."""
    model_config = ConfigDict(extra="forbid", frozen=True)

    max_new_positions_per_week: int | None = Field(default=None, ge=0, le=10)
    stop_atr_mult: Decimal | None = Field(default=None, gt=0, le=10)
    trailing_atr_mult: Decimal | None = Field(default=None, gt=0, le=10)


class PMConfig(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    universe: list[str] = Field(default_factory=lambda: list(DEFAULT_UNIVERSE))
    assignments: dict[str, Literal["rules", "llm"]] = Field(default_factory=lambda: {
        "RULES_100": "rules", "AGENTS_100": "llm", "CORE_SAT": "llm"})
    max_new_positions_per_week: int = Field(default=2, ge=0, le=10)
    stop_atr_mult: Decimal = Field(default=Decimal("2"), gt=0, le=10)
    trailing_atr_mult: Decimal = Field(default=Decimal("2.5"), gt=0, le=10)
    targets_r: list[TargetR] = Field(default_factory=lambda: [TargetR(r=Decimal(2), sell_pct=Decimal(50)),
                                                               TargetR(r=Decimal(4), sell_pct=Decimal(100))])
    min_bars: int = Field(default=60, ge=30, le=400)
    llm: LLMConfig = Field(default_factory=LLMConfig)
    account_overrides: dict[str, PMOverride] = Field(default_factory=dict)

    @model_validator(mode="after")
    def _overrides_assigned(self) -> "PMConfig":
        unknown = sorted(set(self.account_overrides) - set(self.assignments))
        if unknown:
            raise ValueError(f"account_overrides para cuentas sin PM asignado: {unknown}")
        return self

    def for_account(self, acc: str) -> "PMConfig":
        o = self.account_overrides.get(acc)
        if not o:
            return self
        return self.model_copy(update={k: v for k, v in o.model_dump().items() if v is not None})

    @field_validator("universe")
    @classmethod
    def _uni(cls, v: list[str]) -> list[str]:
        return list(dict.fromkeys(s.strip().upper() for s in v if s.strip()))


DEFAULT_GEMS_UNIVERSE = [
    # semis y equipos
    "NVDA", "AMD", "AVGO", "MU", "MRVL", "QCOM", "INTC", "TXN", "ADI", "NXPI", "ON", "MCHP", "LRCX", "AMAT", "KLAC",
    "ASML", "TSM", "SMCI", "CRDO",
    # data centers, redes, hardware
    "ANET", "VRT", "ETN", "DELL", "HPE", "CSCO", "CIEN", "COHR", "LITE", "EQIX", "DLR",
    # energía y potencia
    "CEG", "VST", "NRG", "TLN", "GEV", "NEE", "SO", "DUK", "CCJ", "BWXT", "OKLO", "FSLR", "ENPH", "XOM", "CVX",
    "OXY", "EOG", "SLB", "LNG",
    # software / IA
    "MSFT", "GOOGL", "AMZN", "META", "ORCL", "CRM", "NOW", "PLTR", "SNOW", "ADBE",
]


class GemsConfig(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    universe: list[str] = Field(default_factory=lambda: list(DEFAULT_GEMS_UNIVERSE))
    sec_user_agent_env: str = "SEC_USER_AGENT"
    cache_dir: str = "output/fund-shadow/sec-cache"
    cache_max_age_days: int = Field(default=7, ge=0, le=90)
    min_revenue_growth: Decimal = Decimal("0.10")
    min_drawdown: Decimal = Decimal("-0.20")       # castigo: caída desde el máximo de 52 semanas
    max_net_debt_to_fcf: Decimal = Decimal("4")
    stale_after_days: int = Field(default=150, ge=30, le=400)
    top_n: int = Field(default=8, ge=0, le=40)
    feed_pm: bool = True                           # las top gemas se suman al universo del PM
    llm_writer: bool = False                       # redacción opcional de la ficha (descripción y lectura)

    @field_validator("universe")
    @classmethod
    def _uni(cls, v: list[str]) -> list[str]:
        return list(dict.fromkeys(s.strip().upper() for s in v if s.strip()))


class XConfig(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    inbox_dir: str = "output/fund-shadow/x-inbox"
    max_llm_calls_per_day: int = Field(default=15, ge=0, le=200)  # cupo gratis compartido con otros agentes
    news_window_days: int = Field(default=14, ge=1, le=90)
    sec_window_before_days: int = Field(default=3, ge=0, le=30)
    sec_window_after_days: int = Field(default=5, ge=0, le=30)
    resolve_links: bool = True
    primary_domains: list[str] = Field(default_factory=lambda: [
        "sec.gov", "prnewswire.com", "businesswire.com", "globenewswire.com", "accessnewswire.com",
        "federalreserve.gov", "bls.gov", "bea.gov", "treasury.gov", "energy.gov", "eia.gov"])
    primary_host_prefixes: list[str] = Field(default_factory=lambda: ["investor.", "investors.", "ir."])
    press_domains: list[str] = Field(default_factory=lambda: [
        "reuters.com", "bloomberg.com", "wsj.com", "ft.com", "cnbc.com", "apnews.com", "barrons.com"])


class TechnicalConfig(BaseModel):
    """Cruce con el technical desk (Elliott, Wyckoff, estructura, momentum + moderador)."""
    model_config = ConfigDict(extra="forbid", frozen=True)

    # rutas relativas a la carpeta de trabajo; vacío = sin cruce (los tests quedan aislados)
    eval_globs: list[str] = Field(default_factory=list)
    max_age_days: int = Field(default=10, ge=1, le=60)  # un debate más viejo no entra al paquete
    feed_pm: bool = True


class FundConfig(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    db_path: str = "output/fund-shadow/fund_shadow.sqlite3"
    start_date: date
    core_symbol: str = "SPY"
    benchmark_account: str = "BENCH_SPY"
    deposit_usd: Decimal = Field(default=Decimal("100"), gt=0)
    risk_per_position_pct: Decimal = Field(default=Decimal("1.0"), gt=0, le=100)
    max_positions: int | None = Field(default=None, ge=1)
    min_order_usd: Decimal = Field(default=Decimal("1"), ge=0)
    fee_usd: Decimal = Field(default=Decimal("0"), ge=0)
    slippage_pct: Decimal = Field(default=Decimal("0.15"), ge=0, le=5)
    dividend_withholding_pct: Decimal = Field(default=Decimal("30"), ge=0, le=100)
    stop_near_pct: Decimal = Field(default=Decimal("3"), gt=0, le=50)
    gtc_max_sessions: int = Field(default=20, ge=1, le=250)
    plan_max_backdate_minutes: int = Field(default=60, ge=0, le=1440)
    history_lookback_days: int = Field(default=180, ge=10, le=2000)
    vigia_times_art: list[str] = Field(default_factory=lambda: ["12:00", "16:30"])
    weekly_report_weekday: int = Field(default=4, ge=0, le=6)
    # La plata quieta del satélite se estaciona en core_symbol y se vende primero cuando el PM compra.
    park_idle_cash: bool = True
    blocked_symbols: list[str] = Field(default_factory=lambda: list(DEFAULT_BLOCKED))
    allowed_exceptions: list[str] = Field(default_factory=list)
    accounts: list[AccountConfig]
    pm: PMConfig = Field(default_factory=PMConfig)
    gems: GemsConfig = Field(default_factory=GemsConfig)
    x: XConfig = Field(default_factory=XConfig)
    technical: TechnicalConfig = Field(default_factory=TechnicalConfig)

    @field_validator("core_symbol")
    @classmethod
    def _upper(cls, v: str) -> str:
        return v.strip().upper()

    @field_validator("blocked_symbols", "allowed_exceptions")
    @classmethod
    def _upper_list(cls, v: list[str]) -> list[str]:
        return sorted({s.strip().upper() for s in v if s.strip()})

    @field_validator("vigia_times_art")
    @classmethod
    def _times(cls, v: list[str]) -> list[str]:
        for t in v:
            hh, mm = t.split(":")
            if not (0 <= int(hh) <= 23 and 0 <= int(mm) <= 59):
                raise ValueError(f"hora inválida: {t}")
        return v

    @model_validator(mode="after")
    def _accounts_ok(self) -> "FundConfig":
        ids = [a.account_id for a in self.accounts]
        if len(ids) != len(set(ids)):
            raise ValueError("account_id duplicado")
        if self.benchmark_account not in ids:
            raise ValueError("benchmark_account no está en accounts")
        bench = next(a for a in self.accounts if a.account_id == self.benchmark_account)
        if bench.core_pct != 100:
            raise ValueError("benchmark_account debe tener core_pct=100")
        by_id = {a.account_id: a for a in self.accounts}
        for acc in self.pm.assignments:
            if acc in by_id and by_id[acc].core_pct >= 100:
                raise ValueError(f"pm.assignments: {acc} no es discrecional")
        return self

    def account(self, account_id: str) -> AccountConfig:
        for a in self.accounts:
            if a.account_id == account_id:
                return a
        raise KeyError(f"cuenta desconocida: {account_id}")

    def config_hash(self) -> str:
        payload = json.dumps(self.model_dump(mode="json"), sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(payload.encode()).hexdigest()


def load_config(path: str | Path) -> FundConfig:
    data = json.loads(Path(path).read_text(encoding="utf-8-sig"))
    return FundConfig.model_validate(data)
