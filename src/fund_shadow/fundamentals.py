"""Fundamentals PIT desde XBRL companyfacts de la SEC.

PIT: sólo se usan hechos con `filed` <= fecha de decisión; si un dato se reexpresó después, se
usa la versión vigente a esa fecha. TTM se arma con trimestres de 3 meses; el Q4 se deriva como
anual menos los tres trimestres. Sólo USD (emisores IFRS o en otra moneda quedan sin datos).
"""
from __future__ import annotations

from collections import defaultdict
from datetime import date, timedelta
from decimal import Decimal
from itertools import pairwise

from .models import D

REVENUE = ["RevenueFromContractWithCustomerExcludingAssessedTax", "Revenues", "SalesRevenueNet",
           "RevenueFromContractWithCustomerIncludingAssessedTax"]
NET_INCOME = ["NetIncomeLoss"]
GROSS = ["GrossProfit"]
COST = ["CostOfRevenue", "CostOfGoodsAndServicesSold", "CostOfGoodsSold"]
OP_INCOME = ["OperatingIncomeLoss"]
OCF = ["NetCashProvidedByUsedInOperatingActivities"]
CAPEX = ["PaymentsToAcquirePropertyPlantAndEquipment", "PaymentsToAcquireProductiveAssets"]
CASH = ["CashAndCashEquivalentsAtCarryingValue", "CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalents",
        "Cash"]
STI = ["ShortTermInvestments", "AvailableForSaleSecuritiesDebtSecuritiesCurrent", "MarketableSecuritiesCurrent"]
DEBT_TOTAL = ["LongTermDebt", "DebtLongtermAndShorttermCombinedAmount", "DebtInstrumentCarryingAmount",
              "LongTermDebtAndCapitalLeaseObligationsIncludingCurrentMaturities"]
DEBT_NONCURRENT = ["LongTermDebtNoncurrent", "LongTermDebtAndCapitalLeaseObligations", "LongTermNotesPayable",
                   "SeniorLongTermNotes", "ConvertibleNotesPayable", "NotesPayableNoncurrent"]
DEBT_CURRENT = ["LongTermDebtCurrent", "DebtCurrent", "NotesPayableCurrent",
                "LongTermDebtAndCapitalLeaseObligationsCurrent"]
SHORT_BORROWINGS = ["ShortTermBorrowings", "CommercialPaper"]
DILUTED_SHARES = ["WeightedAverageNumberOfDilutedSharesOutstanding"]


def _d(s: str) -> date:
    return date.fromisoformat(s)


def _facts(cf: dict, tags: list[str], asof: date, unit: str = "USD", taxonomy: str = "us-gaap") -> list[dict]:
    """Une los tags (en orden de preferencia) y deja, por período, la versión vigente a `asof`."""
    best: dict[tuple, tuple] = {}
    tax = (cf.get("facts") or {}).get(taxonomy) or {}
    for prio, tag in enumerate(tags):
        for f in ((tax.get(tag) or {}).get("units") or {}).get(unit, []):
            if not f.get("filed") or _d(f["filed"]) > asof or "end" not in f or f.get("val") is None:
                continue
            key = (f.get("start"), f["end"])
            cand = (prio, -_d(f["filed"]).toordinal(), f)
            # misma prioridad de tag: gana el último presentado; tags más preferidos ganan a los demás
            cur = best.get(key)
            if cur is None or (cand[0], cand[1]) < (cur[0], cur[1]):
                best[key] = cand
    return [v[2] for v in best.values()]


def _days(f: dict) -> int:
    return (_d(f["end"]) - _d(f["start"])).days if f.get("start") else 0


def quarters(facts: list[dict]) -> list[tuple[date, date, Decimal]]:
    q = {(_d(f["start"]), _d(f["end"])): D(f["val"]) for f in facts if f.get("start") and 80 <= _days(f) <= 100}
    ends = {k[1] for k in q}
    # Flujo de caja: los 10-Q informan acumulado del año fiscal (3, 6, 9 meses) y el 10-K el anual.
    # Cada trimestre = acumulado actual - acumulado anterior con el mismo inicio de año fiscal.
    by_start: dict[date, list[tuple[date, Decimal]]] = defaultdict(list)
    for f in facts:
        if f.get("start") and 80 <= _days(f) <= 380:
            by_start[_d(f["start"])].append((_d(f["end"]), D(f["val"])))
    for items in by_start.values():
        for (e0, v0), (e1, v1) in pairwise(sorted(items)):
            if 80 <= (e1 - e0).days <= 100 and e1 not in ends:
                q[(e0 + timedelta(days=1), e1)] = v1 - v0
                ends.add(e1)
    annual = [(_d(f["start"]), _d(f["end"]), D(f["val"])) for f in facts if f.get("start") and 350 <= _days(f) <= 380]
    for s, e, v in annual:
        inside = sorted((k for k in q if k[0] >= s and k[1] <= e), key=lambda k: k[1])
        if any(k[1] == e for k in inside):
            continue
        if len(inside) == 3:
            q[(inside[-1][1].fromordinal(inside[-1][1].toordinal() + 1), e)] = v - sum(q[k] for k in inside)
    return sorted(((s, e, v) for (s, e), v in q.items()), key=lambda x: x[1])


def _chain(qs: list, end_idx: int) -> list | None:
    if end_idx < 3:
        return None
    win = qs[end_idx - 3:end_idx + 1]
    for a, b in zip(win, win[1:], strict=False):
        if not 80 <= (b[1] - a[1]).days <= 100:
            return None
    return win


def ttm_series(facts: list[dict]) -> list[tuple[date, Decimal]]:
    """Lista de (fin de trimestre, suma de los 4 trimestres consecutivos que terminan ahí)."""
    qs = quarters(facts)
    out = []
    for i in range(len(qs)):
        w = _chain(qs, i)
        if w:
            out.append((qs[i][1], sum(x[2] for x in w)))
    if not out:  # sólo anuales
        for f in sorted((f for f in facts if f.get("start") and 350 <= _days(f) <= 380), key=lambda f: f["end"]):
            out.append((_d(f["end"]), D(f["val"])))
    return out


def ttm_at(series: list, end: date) -> Decimal | None:
    for e, v in series:
        if e == end:
            return v
    return None


def ttm_year_before(series: list, end: date) -> Decimal | None:
    for e, v in series:
        if 350 <= (end - e).days <= 380:
            return v
    return None


def latest_instant(cf: dict, tags: list[str], asof: date, unit: str = "USD", taxonomy: str = "us-gaap"):
    fs = [f for f in _facts(cf, tags, asof, unit, taxonomy) if not f.get("start")]
    if not fs:
        return None, None
    f = max(fs, key=lambda f: f["end"])
    return D(f["val"]), _d(f["end"])


def fundamentals(cf: dict, asof: date, stale_days: int = 150) -> dict:
    """Ficha numérica PIT. Las claves faltantes quedan en None y se explican en `flags`."""
    flags: list[str] = []
    out: dict = {"entity": cf.get("entityName"), "asof": asof.isoformat()}
    rev = ttm_series(_facts(cf, REVENUE, asof))
    if not rev:
        flags.append("SIN_INGRESOS_USD_GAAP")
        out["flags"] = flags
        return out
    end, rev_ttm = rev[-1]
    out["period_end"] = end.isoformat()
    out["revenue_ttm"] = rev_ttm
    prev = ttm_year_before(rev, end)
    out["revenue_ttm_prev"] = prev
    out["revenue_growth"] = (rev_ttm / prev - 1) if prev and prev > 0 else None
    # crecimiento un año antes, para ver aceleración / desaceleración
    older = [e for e, _ in rev if 350 <= (end - e).days <= 380]
    if older:
        p1 = ttm_at(rev, older[0])
        p2 = ttm_year_before(rev, older[0])
        out["revenue_growth_prev_year"] = (p1 / p2 - 1) if p1 and p2 and p2 > 0 else None

    def ttm_of(tags):
        s = ttm_series(_facts(cf, tags, asof))
        return ttm_at(s, end), ttm_year_before(s, end)

    ni, ni_prev = ttm_of(NET_INCOME)
    gp, gp_prev = ttm_of(GROSS)
    op, _ = ttm_of(OP_INCOME)
    ocf, _ = ttm_of(OCF)
    capex, _ = ttm_of(CAPEX)
    out.update(net_income_ttm=ni, net_income_ttm_prev=ni_prev, operating_income_ttm=op, ocf_ttm=ocf,
               capex_ttm=capex)
    if gp is None:  # sin GrossProfit: ventas - costo de ventas
        cost, cost_prev = ttm_of(COST)
        gp = rev_ttm - cost if cost is not None else None
        gp_prev = prev - cost_prev if cost_prev is not None and prev else None
    out["gross_margin"] = gp / rev_ttm if gp is not None and rev_ttm else None
    out["gross_margin_prev"] = gp_prev / prev if gp_prev is not None and prev else None
    out["operating_margin"] = op / rev_ttm if op is not None and rev_ttm else None
    out["fcf_ttm"] = ocf - capex if ocf is not None and capex is not None else None
    if out["fcf_ttm"] is None:
        flags.append("SIN_FCF")
    cash, _ = latest_instant(cf, CASH, asof)
    sti, _ = latest_instant(cf, STI, asof)
    debt, _ = latest_instant(cf, DEBT_TOTAL, asof)
    if debt is None:
        dn, _ = latest_instant(cf, DEBT_NONCURRENT, asof)
        dc, _ = latest_instant(cf, DEBT_CURRENT, asof)
        debt = (dn or Decimal(0)) + (dc or Decimal(0)) if (dn is not None or dc is not None) else None
    sb, _ = latest_instant(cf, SHORT_BORROWINGS, asof)
    if sb is not None:
        debt = (debt or Decimal(0)) + sb
    if debt is None:
        flags.append("DEUDA_NO_INFORMADA")  # nunca se asume cero
    out["cash"] = (cash or Decimal(0)) + (sti or Decimal(0)) if cash is not None or sti is not None else None
    out["debt"] = debt
    out["net_debt"] = debt - out["cash"] if out["cash"] is not None and debt is not None else None
    sh, _ = latest_instant(cf, ["EntityCommonStockSharesOutstanding"], asof, "shares", "dei")
    out["shares"] = sh
    if sh is None:
        flags.append("SIN_ACCIONES_EN_CIRCULACION")
    dq = quarters(_facts(cf, DILUTED_SHARES, asof, "shares"))
    if len(dq) >= 5:
        last, year_ago = dq[-1], [x for x in dq if 350 <= (dq[-1][1] - x[1]).days <= 380]
        if year_ago and year_ago[0][2] > 0:
            out["dilution_yoy"] = last[2] / year_ago[0][2] - 1
    if (asof - end).days > stale_days:
        flags.append("DATOS_VIEJOS")
    out["flags"] = flags
    return out


def valuation(f: dict, price: Decimal | None, price_year_ago: Decimal | None = None) -> dict:
    out: dict = {"price": price}
    sh, rev = f.get("shares"), f.get("revenue_ttm")
    if price is None or not sh:
        return out
    mcap = price * sh
    out["market_cap"] = mcap
    if rev:
        out["ps"] = mcap / rev
    ni = f.get("net_income_ttm")
    out["pe"] = mcap / ni if ni and ni > 0 else None
    if f.get("net_debt") is not None and rev:
        out["ev_sales"] = (mcap + f["net_debt"]) / rev
    if f.get("fcf_ttm") is not None:
        out["fcf_yield"] = f["fcf_ttm"] / mcap
    prev = f.get("revenue_ttm_prev")
    if price_year_ago and prev:
        out["ps_year_ago"] = price_year_ago * sh / prev
    return out
