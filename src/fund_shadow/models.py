"""Contratos: plan JSON v1, velas y utilidades de tiempo/decimales."""
from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from decimal import ROUND_DOWN, Decimal
from typing import Annotated, Literal, Union
from zoneinfo import ZoneInfo

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, field_validator, model_validator

from . import PLAN_SCHEMA_VERSION

NY = ZoneInfo("America/New_York")
ART = ZoneInfo("America/Argentina/Buenos_Aires")
UTC = ZoneInfo("UTC")
SESSION_OPEN = time(9, 30)
SESSION_CLOSE = time(16, 0)
BAR_FINAL_AFTER = timedelta(minutes=30)  # una vela diaria se considera final 30' después del cierre
ZERO = Decimal("0")
EPS = Decimal("0.00000001")
SYMBOL_PATTERN = r"^[A-Z][A-Z0-9.\-]{0,9}$"


def D(value) -> Decimal:
    """Convierte a Decimal sin artefactos binarios de float."""
    if isinstance(value, Decimal):
        return value
    if isinstance(value, float):
        return Decimal(repr(round(value, 8)))
    return Decimal(str(value))


def q_shares(value: Decimal) -> Decimal:
    return value.quantize(Decimal("0.00000001"), rounding=ROUND_DOWN)


def pkey(value) -> str:
    """Clave canónica de un precio (120, 120.0 y 120.00000000 -> '120')."""
    return format(D(value).normalize(), "f")


def q_money(value: Decimal) -> Decimal:
    return value.quantize(Decimal("0.00000001"))


def session_open(d: date) -> datetime:
    return datetime.combine(d, SESSION_OPEN, tzinfo=NY)


def session_close(d: date) -> datetime:
    return datetime.combine(d, SESSION_CLOSE, tzinfo=NY)


def bar_is_final(d: date, now: datetime) -> bool:
    return now >= session_close(d) + BAR_FINAL_AFTER


def iso_week_key(d: date) -> str:
    y, w, _ = d.isocalendar()
    return f"{y}-W{w:02d}"


def iso(dt: datetime) -> str:
    return dt.astimezone(UTC).isoformat()


def parse_dt(s: str) -> datetime:
    return datetime.fromisoformat(s)


@dataclass(frozen=True)
class Bar:
    symbol: str
    session_date: date
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    volume: Decimal = ZERO


@dataclass(frozen=True)
class CorporateAction:
    symbol: str
    ex_date: date
    kind: Literal["SPLIT", "DIVIDEND"]
    value: Decimal  # SPLIT: ratio nuevas/viejas (10 = 10:1, 0.1 = reverse). DIVIDEND: USD por acción


@dataclass(frozen=True)
class AssetInfo:
    symbol: str
    quote_type: str  # EQUITY | ETF | otro
    name: str = ""


# ---------------------------------------------------------------- plan v1

class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class Target(_Strict):
    price: Decimal = Field(gt=0)
    sell_pct: Decimal = Field(gt=0, le=100)


def _check_targets(targets: list[Target]) -> list[Target]:
    prices = [t.price for t in targets]
    if prices != sorted(prices) or len(set(prices)) != len(prices):
        raise ValueError("targets deben estar en orden ascendente y sin repetir")
    return targets


class _SymbolAction(_Strict):
    symbol: str = Field(pattern=SYMBOL_PATTERN)
    reason: str = Field(min_length=3, max_length=600)

    @field_validator("symbol", mode="before")
    @classmethod
    def _up(cls, v):
        return v.strip().upper() if isinstance(v, str) else v


class BuyAction(_SymbolAction):
    type: Literal["BUY"]
    amount_usd: Decimal | None = Field(default=None, gt=0)  # None => sizing por riesgo máximo
    order_type: Literal["MARKET", "LIMIT"] = "MARKET"
    limit_price: Decimal | None = Field(default=None, gt=0)
    time_in_force: Literal["DAY", "GTC"] = "DAY"
    stop_price: Decimal | None = Field(default=None, gt=0)  # None solo si suma a una posición con stop
    targets: list[Target] = Field(default_factory=list, max_length=5)

    @field_validator("targets")
    @classmethod
    def _targets(cls, v):
        return _check_targets(v)

    @model_validator(mode="after")
    def _limit(self):
        if (self.order_type == "LIMIT") != (self.limit_price is not None):
            raise ValueError("limit_price es obligatorio sólo para LIMIT")
        return self


class SellAction(_SymbolAction):
    type: Literal["SELL"]
    shares: Decimal | None = Field(default=None, gt=0)
    sell_all: bool = False
    order_type: Literal["MARKET", "LIMIT"] = "MARKET"
    limit_price: Decimal | None = Field(default=None, gt=0)
    time_in_force: Literal["DAY", "GTC"] = "DAY"

    @model_validator(mode="after")
    def _qty(self):
        if (self.shares is None) == (not self.sell_all):
            raise ValueError("indicar exactamente uno: shares o sell_all=true")
        if (self.order_type == "LIMIT") != (self.limit_price is not None):
            raise ValueError("limit_price es obligatorio sólo para LIMIT")
        return self


class RaiseStopAction(_SymbolAction):
    type: Literal["RAISE_STOP"]
    stop_price: Decimal = Field(gt=0)


class SetTargetsAction(_SymbolAction):
    type: Literal["SET_TARGETS"]
    targets: list[Target] = Field(min_length=1, max_length=5)

    @field_validator("targets")
    @classmethod
    def _targets(cls, v):
        return _check_targets(v)


class CancelAction(_Strict):
    type: Literal["CANCEL"]
    order_id: str = Field(min_length=3, max_length=120)
    reason: str = Field(min_length=3, max_length=600)


class WatchItem(_Strict):
    symbol: str = Field(pattern=SYMBOL_PATTERN)
    zone_low: Decimal = Field(gt=0)
    zone_high: Decimal = Field(gt=0)
    reason: str = Field(min_length=3, max_length=600)

    @field_validator("symbol", mode="before")
    @classmethod
    def _up(cls, v):
        return v.strip().upper() if isinstance(v, str) else v

    @model_validator(mode="after")
    def _zone(self):
        if self.zone_low > self.zone_high:
            raise ValueError("zone_low > zone_high")
        return self


Action = Annotated[
    Union[BuyAction, SellAction, RaiseStopAction, SetTargetsAction, CancelAction],
    Field(discriminator="type"),
]


class PlanV1(_Strict):
    schema_version: Literal["fund-shadow-plan-v1"]
    plan_id: str = Field(pattern=r"^[A-Za-z0-9_.:\-]{2,80}$")
    account_id: str
    created_at: AwareDatetime
    source_agent: str = Field(min_length=2, max_length=60)
    summary: str = Field(default="", max_length=4000)
    actions: list[Action] = Field(default_factory=list, max_length=40)
    watchlist: list[WatchItem] = Field(default_factory=list, max_length=40)

    def canonical_json(self) -> str:
        return json.dumps(self.model_dump(mode="json"), sort_keys=True, separators=(",", ":"))

    def plan_hash(self) -> str:
        return hashlib.sha256(self.canonical_json().encode()).hexdigest()


assert PLAN_SCHEMA_VERSION == "fund-shadow-plan-v1"
