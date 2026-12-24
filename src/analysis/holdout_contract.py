"""Preregistered contract for the prospective (holdout) evaluation.

The contract (``config/holdout_contract.json``) fixes, before any result is seen,
the cohort, the primary metric, the costs, how independence is handled and the
approval rule. This module only applies it. Fixing the sample against optional
stopping: the evaluated sample is the **first** k decisions after the freeze, in
chronological order, with the smallest k that reaches ``min_n`` outcomes on
``min_dates`` distinct decision dates. Later decisions do not change the
verdict; they are reported as post-target information.

A contract only governs a freeze taken after it was registered
(``registered_at <= frozen_at``). For an earlier freeze the evaluation is shown
as not preregistered. Audit-only: it never feeds scores, plans or orders.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Optional

import numpy as np
import pandas as pd

from src.analysis.audit_inference import SELL_ACTIONS, decision_dates, mean_interval

ROOT = Path(__file__).resolve().parents[2]
CONTRACT_PATH = ROOT / "config" / "holdout_contract.json"

# Status values (stable: renderers branch on them, never on the label).
NOT_PREREGISTERED = "NOT_PREREGISTERED"
INVALID_FREEZE = "INVALID_FREEZE"
IN_PROGRESS = "IN_PROGRESS"
APPROVED = "APPROVED"
REJECTED = "REJECTED"
INCONCLUSIVE = "INCONCLUSIVE"

LABELS = {
    NOT_PREREGISTERED: "no preregistrado (el freeze es anterior al contrato)",
    INVALID_FREEZE: "invalido: reglas modificadas despues del freeze",
    IN_PROGRESS: "en curso: no evaluable",
    APPROVED: "APROBADO",
    REJECTED: "RECHAZADO",
    INCONCLUSIVE: "NO CONCLUYENTE",
}


@dataclass(frozen=True)
class HoldoutEvaluation:
    status: str
    label: str
    contract_version: str
    contract_sha256: str
    horizon: str
    n: int  # outcomes in the evaluated (or, while in progress, available) sample
    n_dates: int
    min_n: int
    min_dates: int
    primary: dict  # interval dict of the net excess at the primary cost
    sensitivity: dict  # same metric at the sensitivity cost
    pending: int = 0  # decisions inside the sample still without a matured outcome
    excluded_no_benchmark: int = 0
    post_target_n: int = 0
    secondary: dict = field(default_factory=dict)
    cost_label: str = ""
    sensitivity_label: str = ""


def load_contract(path: Path = CONTRACT_PATH) -> Optional[dict]:
    if not path.is_file():
        return None
    return json.loads(path.read_text(encoding="utf-8"))


def contract_sha256(contract: dict) -> str:
    return hashlib.sha256(json.dumps(contract, sort_keys=True).encode()).hexdigest()


def _side(decisions: pd.Series) -> np.ndarray:
    upper = decisions.astype("string").str.upper().str.strip()
    return np.where(upper.isin(SELL_ACTIONS), -1.0, 1.0)


def _costs(rows: pd.DataFrame, cost_cfg: dict) -> Any:
    """Cost of each decision, as a fraction.

    ``cost_bps_per_order`` charges one amount per order (v2: a buy also pays its
    exit, a sell is a single order). ``cost_bps`` is a flat total (v1).
    """
    if "cost_bps_per_order" not in cost_cfg:
        return float(cost_cfg["cost_bps"]) / 10_000.0
    orders = cost_cfg["orders"]
    side = _side(rows["decision"])
    count = np.where(side < 0, float(orders["SELL"]), float(orders["BUY"]))
    return count * float(cost_cfg["cost_bps_per_order"]) / 10_000.0


def _excess(rows: pd.DataFrame, horizon: str, cost_cfg: dict) -> pd.Series:
    gross = pd.to_numeric(rows[f"effective_outcome_{horizon}"], errors="coerce")
    bench = pd.to_numeric(rows.get(f"benchmark_return_{horizon}"), errors="coerce")
    side = _side(rows["decision"]) if "decision" in rows.columns else 1.0
    return (gross - _costs(rows, cost_cfg)) - side * bench


def _cost_label(cost_cfg: dict) -> str:
    if "cost_bps_per_order" not in cost_cfg:
        return f"{float(cost_cfg['cost_bps']):g} pb"
    bps, orders = float(cost_cfg["cost_bps_per_order"]), cost_cfg["orders"]
    return f"{bps:g} pb por orden (compra {bps * orders['BUY']:g}, venta {bps * orders['SELL']:g})"


def _interval(rows: pd.DataFrame, horizon: str, cost_cfg: dict) -> dict:
    if rows.empty:
        return {"estimate": None, "lower": None, "upper": None, "n_dates": 0}
    return mean_interval(decision_dates(rows["decided_at"]), _excess(rows, horizon, cost_cfg), horizon)


def evaluate_holdout(
    cohort: pd.DataFrame,
    contract: dict,
    *,
    frozen_since: Optional[str],
    freeze_ok: Optional[bool],
) -> HoldoutEvaluation:
    """Apply ``contract`` to the bot-only decisions taken after ``frozen_since``.

    ``cohort`` must carry decided_at, decision, effective_outcome_<h> and
    benchmark_return_<h> (as prepared by the viability audit).
    """
    primary_cfg = contract["primary"]
    rule = contract["decision_rule"]
    horizon = primary_cfg["horizon"]
    min_n, min_dates = int(rule["min_n"]), int(rule["min_dates"])

    data = cohort.copy()
    data["_t"] = pd.to_datetime(data.get("decided_at"), utc=True, errors="coerce")
    data = data.dropna(subset=["_t"]).sort_values("_t", kind="stable")
    outcome = pd.to_numeric(data.get(f"effective_outcome_{horizon}"), errors="coerce")
    bench = pd.to_numeric(data.get(f"benchmark_return_{horizon}"), errors="coerce")
    matured = outcome.notna()
    no_bench = matured & bench.isna()
    data = data[~no_bench]  # matured but unmeasurable against the benchmark
    matured = matured[~no_bench]
    dates = decision_dates(data["decided_at"])

    # Smallest prefix with min_n decisions on min_dates distinct dates.
    k = None
    seen: set = set()
    for i, label in enumerate(dates.tolist(), start=1):
        seen.add(label)
        if i >= min_n and len(seen) >= min_dates:
            k = i
            break

    sample = data.iloc[:k] if k else data
    pending = int((~matured.iloc[: len(sample)]).sum())
    evaluable = sample[matured.iloc[: len(sample)].to_numpy()]
    primary = _interval(evaluable, horizon, primary_cfg)
    sensitivity = _interval(evaluable, horizon, contract["sensitivity"])

    gross = pd.to_numeric(evaluable.get(f"effective_outcome_{horizon}"), errors="coerce")
    net = gross - _costs(evaluable, primary_cfg) if len(evaluable) else gross
    secondary = {
        "net_ev": float(net.mean()) if len(evaluable) else None,
        "win_rate": float((net > 0).mean()) if len(evaluable) else None,
    }

    registered = pd.Timestamp(contract["registered_at"])
    if frozen_since is None or pd.Timestamp(frozen_since, tz="UTC") < registered.tz_convert("UTC"):
        status = NOT_PREREGISTERED
    elif freeze_ok is False:
        status = INVALID_FREEZE
    elif k is None or pending:
        status = IN_PROGRESS
    elif primary.get("lower") is not None and primary["lower"] > 0:
        status = APPROVED
    elif primary.get("upper") is not None and primary["upper"] < 0:
        status = REJECTED
    else:
        status = INCONCLUSIVE

    return HoldoutEvaluation(
        status=status,
        label=LABELS[status],
        contract_version=str(contract.get("version")),
        contract_sha256=contract_sha256(contract),
        horizon=horizon,
        n=int(len(evaluable)),
        n_dates=int(decision_dates(evaluable["decided_at"]).nunique()) if len(evaluable) else 0,
        min_n=min_n,
        min_dates=min_dates,
        primary=primary,
        sensitivity=sensitivity,
        pending=pending,
        excluded_no_benchmark=int(no_bench.sum()),
        post_target_n=int(len(data) - k) if k else 0,
        secondary=secondary,
        cost_label=_cost_label(primary_cfg),
        sensitivity_label=_cost_label(contract["sensitivity"]),
    )


def as_dict(evaluation: HoldoutEvaluation) -> dict[str, Any]:
    return {key: getattr(evaluation, key) for key in evaluation.__dataclass_fields__}
