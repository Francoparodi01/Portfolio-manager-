"""
scripts/run_opportunity.py — Pipeline de análisis de oportunidades externas.

Responde: "Si hoy tuviera que incorporar candidatos nuevos, ¿cuáles son los mejores?"

Flujo:
  1. Carga posiciones actuales desde DB (para contexto de competencia)
  2. Descarga macro (reutiliza fetch_macro)
  3. Screener: filtra universo por liquidez, tendencia, RS, vol
  4. Scorer: técnico + macro + momentum + asimetría upside/downside
  5. Entry Engine: COMPRABLE_AHORA / EN_VIGILANCIA / DESCARTAR
  6. Render HTML → stdout (Telegram lo captura)

Uso:
  python scripts/run_opportunity.py
  python scripts/run_opportunity.py --universe NVDA AMD AVGO MU TSM
  python scripts/run_opportunity.py --no-telegram --no-persist
  python scripts/run_opportunity.py --no-telegram
  python scripts/run_opportunity.py --period 1y --max 8 --no-persist
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
from datetime import datetime, timezone
from uuid import uuid4
from zoneinfo import ZoneInfo

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from src.core.config import get_config
from src.core.logger import get_logger
from src.core.market_calendar import is_trading_day
from src.collector.db import PortfolioDatabase
from src.collector.data.normalizer import is_market_ticker_candidate
from src.collector.notifier import TelegramNotifier
from src.collector.cocos_history import candles_to_frame, overlay_compatible_volume
from src.collector.portfolio_quality import (
    normalize_positions_with_fresh_market_prices,
    price_discrepancy_warnings,
)
from src.analysis.macro import fetch_macro, get_macro_regime
from src.analysis.opportunity_screener import (
    CandidateStatus,
    run_opportunity_analysis,
    render_opportunity_report,
    COCOS_UNIVERSE_DEFAULT,
)
from src.analysis.radar_discovery import (
    BENCHMARK_TICKERS,
    RadarDiscoveryStore,
    build_discovery_observations,
    discovery_scoring_version,
)
from src.analysis.radar_setup_shadow import (
    RADAR_SETUP_SHADOW_VERSION,
    RADAR_SETUP_TRIGGER_WINDOW_SESSIONS,
)
from src.analysis.manual_market_events import (
    ManualMarketEvent,
    active_event_risk_by_ticker,
    render_manual_market_events_html,
)
from src.analysis.signal_aggregator import load_sentiment_contexts
from src.analysis.thesis_shadow import is_stale_forecast
from src.analysis.audit_scope import (
    classify_decision_audit_scope,
    ensure_decision_audit_scope_columns,
    is_regular_market_session,
    run_id_to_db,
)

logger = get_logger(__name__)
ART_TZ = ZoneInfo("America/Argentina/Buenos_Aires")
RADAR_DISCOVERY_LEDGER_ENABLED = os.getenv(
    "RADAR_DISCOVERY_LEDGER_ENABLED", "false"
).lower() == "true"


def _filter_operable_cocos_assets(
    assets: list[dict],
) -> tuple[list[dict], list[str]]:
    valid = [
        asset
        for asset in assets
        if is_market_ticker_candidate(str(asset.get("ticker") or ""))
    ]
    invalid = sorted({
        str(asset.get("ticker") or "").upper()
        for asset in assets
        if not is_market_ticker_candidate(str(asset.get("ticker") or ""))
    })
    return valid, invalid


def _portfolio_equity_total(
    positions: list[dict],
    cash_ars: float,
    snapshot_total_ars: float,
) -> float:
    invested = sum(
        float(p.get("market_value", 0) or 0)
        for p in positions or []
    )
    cash = max(float(cash_ars or 0.0), 0.0)
    if invested > 0 or cash > 0:
        return invested + cash
    return max(float(snapshot_total_ars or 0.0), 0.0)


async def _load_portfolio(cfg, owner_chat_id: int | None = None):
    """Carga posiciones actuales y scores del pipeline si existen."""
    db = PortfolioDatabase(cfg.database.url)
    await db.connect()
    try:
        snap = await db.get_latest_snapshot(owner_chat_id=owner_chat_id)
        configured_owner = str(cfg.scraper.telegram_chat_id or "").strip()
        can_use_legacy_snapshot = (
            owner_chat_id is not None
            and configured_owner.isdigit()
            and int(configured_owner) == int(owner_chat_id)
        )
        if not snap and can_use_legacy_snapshot:
            snap = await db.get_latest_snapshot()
            if snap:
                logger.warning(
                    "Portfolio cargado desde snapshot legacy sin owner; "
                    "los snapshots nuevos quedaran atribuidos al chat configurado"
                )
        if not snap:
            logger.warning("Sin snapshots en DB — corriendo sin contexto de cartera")
            return [], 0.0, 0.0

        positions = snap.get("positions", [])
        cash_ars  = float(snap.get("cash_ars", 0))
        try:
            positions = normalize_positions_with_fresh_market_prices(
                positions,
                await db.get_latest_market_prices(),
                reference_at=snap.get("scraped_at"),
            )
            discrepancies = price_discrepancy_warnings(positions)
            if discrepancies:
                for item in discrepancies[:8]:
                    logger.warning(
                        "Precio portfolio vs market_prices discrepante en radar: %s snapshot=%s market=%s diff=%+.1f%%",
                        item.get("ticker"),
                        item.get("snapshot_price"),
                        item.get("market_price"),
                        float(item.get("discrepancy_pct") or 0.0) * 100.0,
                    )
        except Exception as exc:
            logger.warning("No se pudo auditar frescura de portfolio: %s", exc)
        total_ars = _portfolio_equity_total(
            positions,
            cash_ars,
            float(snap.get("total_value_ars", 0) or 0),
        )
        return positions, total_ars, cash_ars
    finally:
        await db.close()


async def _load_portfolio_scores(
    cfg,
    tickers: list[str],
    owner_chat_id: int | None = None,
) -> dict[str, float]:
    """
    Intenta cargar los scores más recientes del decision_log para tickers del portfolio.
    Esto permite comparar candidatos nuevos vs posiciones actuales.
    """
    db = PortfolioDatabase(cfg.database.url)
    scores = {}
    try:
        await db.connect()
        pool = await db.get_pool()
        if pool and tickers:
            async with pool.acquire() as conn:
                rows = await conn.fetch(
                    """
                    SELECT DISTINCT ON (ticker) ticker, final_score
                    FROM decision_log
                    WHERE ticker = ANY($1::text[])
                      AND ($2::bigint IS NULL OR owner_chat_id = $2)
                    ORDER BY ticker, decided_at DESC
                    """,
                    [t.upper() for t in tickers],
                    owner_chat_id,
                )
            scores = {r["ticker"]: float(r["final_score"]) for r in rows}
    except Exception as e:
        logger.debug(f"No se pudieron cargar scores históricos: {e}")
    finally:
        try:
            await db.close()
        except Exception:
            pass
    return scores


async def _load_latest_radar_outcomes(
    cfg,
    tickers: list[str],
    owner_chat_id: int | None = None,
) -> dict[str, dict]:
    """Carga la última idea radar madura por ticker, sin recalcular outcomes."""
    normalized = sorted({str(t or "").upper().strip() for t in tickers if str(t or "").strip()})
    if not normalized:
        return {}
    db = PortfolioDatabase(cfg.database.url)
    try:
        await db.connect()
        pool = await db.get_pool()
        async with pool.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT DISTINCT ON (ticker)
                    ticker,
                    (decided_at AT TIME ZONE 'America/Argentina/Buenos_Aires')::date AS decision_day,
                    COALESCE(executable_outcome_5d, outcome_5d) AS outcome_5d,
                    COALESCE(executable_outcome_10d, outcome_10d) AS outcome_10d,
                    COALESCE(executable_outcome_20d, outcome_20d) AS outcome_20d,
                    COALESCE(executable_outcome_40d, outcome_40d) AS outcome_40d
                FROM decision_log
                WHERE ticker = ANY($1::text[])
                  AND COALESCE(source, layers->>'source') = 'radar'
                  AND COALESCE(metric_scope, 'radar_audit') = 'radar_audit'
                  AND (
                      COALESCE(executable_outcome_5d, outcome_5d) IS NOT NULL
                      OR COALESCE(executable_outcome_10d, outcome_10d) IS NOT NULL
                      OR COALESCE(executable_outcome_20d, outcome_20d) IS NOT NULL
                      OR COALESCE(executable_outcome_40d, outcome_40d) IS NOT NULL
                  )
                  AND (
                      ($2::bigint IS NULL AND owner_chat_id IS NULL)
                      OR owner_chat_id = $2
                      OR owner_chat_id IS NULL
                  )
                ORDER BY
                    ticker,
                    (owner_chat_id = $2::bigint) DESC NULLS LAST,
                    decided_at DESC
                """,
                normalized,
                owner_chat_id,
            )
        return {
            str(row["ticker"]): {
                "decided_at": row["decision_day"],
                "outcomes": {
                    horizon: (
                        float(row[f"outcome_{horizon}d"])
                        if row[f"outcome_{horizon}d"] is not None
                        else None
                    )
                    for horizon in (5, 10, 20, 40)
                },
            }
            for row in rows
        }
    except Exception as exc:
        logger.warning("No se pudieron cargar devoluciones históricas del radar: %s", exc)
        return {}
    finally:
        try:
            await db.close()
        except Exception:
            pass


def _attach_latest_radar_outcomes(report, contexts: dict[str, dict]) -> int:
    attached = 0
    for candidate in list(getattr(report, "candidates", []) or []):
        context = contexts.get(str(candidate.ticker or "").upper().strip())
        if not context:
            continue
        candidate.prior_radar_decided_at = context.get("decided_at")
        candidate.prior_radar_outcomes = dict(context.get("outcomes") or {})
        attached += 1
    return attached


async def _load_cocos_universe_assets(cfg) -> list[dict]:
    db = PortfolioDatabase(cfg.database.url)
    await db.connect()
    try:
        return await db.get_cocos_universe_assets()
    finally:
        await db.close()


async def _load_cocos_history_frames(
    cfg,
    assets: list[dict],
    limit: int = 260,
    *,
    volume_overlay_source: str | None = None,
    volume_overlay_max_close_difference: float = 0.05,
) -> dict:
    frames: dict = {}
    db = PortfolioDatabase(cfg.database.url)
    await db.connect()
    try:
        semaphore = asyncio.Semaphore(5)

        async def _load_one(asset: dict):
            async with semaphore:
                rows = await db.get_market_candles(
                    asset["ticker"],
                    asset_type=asset.get("asset_type"),
                    limit=limit,
                )
            frame = candles_to_frame(rows)
            if volume_overlay_source and not frame.empty:
                async with semaphore:
                    volume_rows = await db.get_market_candles(
                        asset["ticker"],
                        asset_type=asset.get("asset_type"),
                        source=volume_overlay_source,
                        limit=limit,
                    )
                frame = overlay_compatible_volume(
                    frame,
                    candles_to_frame(volume_rows),
                    source=volume_overlay_source,
                    max_close_difference=volume_overlay_max_close_difference,
                )
            return (asset["ticker"], frame) if len(frame) >= 60 else None

        loaded = await asyncio.gather(*(_load_one(asset) for asset in assets))
        for item in loaded:
            if item is not None:
                ticker, frame = item
                frames[ticker] = frame
        if frames and hasattr(db, "get_market_price_samples"):
            samples = await db.get_market_price_samples(list(frames))
            frames = _append_intraday_price_samples(frames, samples)
    finally:
        await db.close()
    return frames


def _append_intraday_price_samples(frames: dict, samples: list[dict]) -> dict:
    """Agrega una vela provisional en memoria para la rueda todavía no cerrada."""
    by_ticker: dict[str, list[dict]] = {}
    for sample in samples or []:
        ticker = str(sample.get("ticker") or "").upper().strip()
        price = float(sample.get("last_price") or 0.0)
        ts = sample.get("ts")
        if not ticker or price <= 0 or not isinstance(ts, datetime):
            continue
        if ts.tzinfo is None:
            ts = ts.replace(tzinfo=timezone.utc)
        normalized = dict(sample)
        normalized["ts"] = ts
        normalized["last_price"] = price
        by_ticker.setdefault(ticker, []).append(normalized)

    result = dict(frames or {})
    for ticker, ticker_samples in by_ticker.items():
        frame = result.get(ticker)
        if frame is None or frame.empty:
            continue
        ticker_samples.sort(key=lambda row: row["ts"])
        sample_day = ticker_samples[-1]["ts"].astimezone(ART_TZ).date()
        if not is_trading_day(sample_day):
            continue
        last_index = frame.index[-1]
        if getattr(last_index, "tzinfo", None) is None:
            last_day = last_index.to_pydatetime().replace(tzinfo=timezone.utc).astimezone(ART_TZ).date()
        else:
            last_day = last_index.to_pydatetime().astimezone(ART_TZ).date()
        if sample_day <= last_day:
            continue

        import pandas as pd

        prices = [row["last_price"] for row in ticker_samples]
        volumes = [float(row.get("volume") or 0.0) for row in ticker_samples]
        last_ts = ticker_samples[-1]["ts"]
        provisional = pd.DataFrame(
            [{
                "Open": prices[0],
                "High": max(prices),
                "Low": min(prices),
                "Close": prices[-1],
                "Volume": max(volumes) if volumes else 0.0,
                "Source": "market_prices_intraday",
            }],
            index=pd.DatetimeIndex([last_ts], name=frame.index.name),
        )
        attrs = dict(frame.attrs)
        combined = pd.concat([frame, provisional]).sort_index()
        source_counts = dict(attrs.get("candle_source_counts") or {})
        source_counts["market_prices_intraday"] = 1
        attrs["candle_source_counts"] = source_counts
        attrs["candle_sources"] = tuple(sorted(source_counts))
        attrs["has_reconstructed_candles"] = bool(attrs.get("has_reconstructed_candles", False))
        combined.attrs = attrs
        result[ticker] = combined
    return result


async def _load_active_manual_market_events(cfg) -> list[ManualMarketEvent]:
    db = PortfolioDatabase(cfg.database.url)
    await db.connect()
    try:
        return await db.get_active_manual_market_events()
    finally:
        await db.close()


async def _load_latest_shadow_contexts(
    cfg,
    tickers: list[str],
    owner_chat_id: int | None = None,
) -> dict[str, dict]:
    """Carga el último shadow 20r para mostrar contexto en el radar.

    Es una capa descriptiva: no cambia ranking, status, sizing ni persistencia operativa.
    Un pronóstico viejo se descarta: el radar lo mostraría como si fuera de hoy.
    """
    clean_tickers = sorted({str(t or "").upper().strip() for t in tickers if str(t or "").strip()})
    if not clean_tickers:
        return {}

    db = PortfolioDatabase(cfg.database.url)
    await db.connect()
    try:
        pool = await db.get_pool()
        if not pool:
            return {}
        shadow_owner = int(owner_chat_id) if owner_chat_id is not None else 0
        async with pool.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT DISTINCT ON (f.ticker)
                    f.ticker,
                    f.expected_return AS expected_return_20,
                    f.probability_up AS probability_up_20,
                    f.thesis_action,
                    f.thesis_confidence,
                    f.as_of_ts,
                    f.model_version
                FROM shadow_thesis_forecasts f
                WHERE f.owner_chat_id = $1
                  AND f.horizon_sessions = 20
                  AND f.ticker = ANY($2::text[])
                  AND f.run_id = (
                      SELECT run_id
                      FROM shadow_thesis_runs
                      WHERE owner_chat_id = $1
                      ORDER BY as_of_ts DESC, captured_at DESC
                      LIMIT 1
                  )
                ORDER BY f.ticker, f.as_of_ts DESC
                """,
                shadow_owner,
                clean_tickers,
            )
        return {
            str(row["ticker"]).upper(): dict(row)
            for row in rows
            if not is_stale_forecast(row["as_of_ts"])
        }
    finally:
        await db.close()


def _apply_manual_event_risk_to_report(report, risk_by_ticker: dict[str, str]) -> int:
    if not report or not risk_by_ticker:
        return 0

    actionable = {
        CandidateStatus.COMPRABLE_AHORA,
        CandidateStatus.COMPRA_HABILITADA,
        CandidateStatus.SWAP_CANDIDATO,
    }
    changed = 0
    for candidate in getattr(report, "candidates", []) or []:
        ticker = str(getattr(candidate, "ticker", "") or "").upper()
        reason = risk_by_ticker.get(ticker)
        if not reason:
            continue
        candidate.alerts.append(f"EVENT_RISK: {reason}")
        if candidate.status in actionable:
            candidate.status = CandidateStatus.VIGILANCIA_A
            candidate.why_not_now = (
                f"{candidate.why_not_now}; {reason}"
                if candidate.why_not_now else reason
            )
            candidate.action_concreta = "No comprar ahora: catalyst/evento manual activo; revalidar post-evento."
            changed += 1

    candidates = list(getattr(report, "candidates", []) or [])
    report.comprable_ahora = [c for c in candidates if c.status == CandidateStatus.COMPRABLE_AHORA]
    report.compra_habilitada = [c for c in candidates if c.status == CandidateStatus.COMPRA_HABILITADA]
    report.swap_candidatos = [c for c in candidates if c.status == CandidateStatus.SWAP_CANDIDATO]
    report.en_vigilancia = [
        c for c in candidates
        if c.status in (CandidateStatus.VIGILANCIA_A, CandidateStatus.VIGILANCIA_B, CandidateStatus.VIGILANCIA_C)
    ]
    return changed


def _enum_value(value) -> str:
    return str(getattr(value, "value", value) or "")


def _radar_candidate_layers(candidate) -> dict:
    asym = candidate.asymmetry
    edge = candidate.edge
    payload = {
        "source": "radar",
        "candidate_status": _enum_value(candidate.status),
        "trade_type": _enum_value(candidate.trade_type),
        "technical": {"raw": candidate.tech_score},
        "macro": {"raw": candidate.macro_score},
        "sentiment": {"raw": candidate.sentiment_score},
        "momentum": {"raw": candidate.momentum_score},
        "reversion_shadow": {
            "score": float(getattr(candidate, "reversion_score", 0.0) or 0.0),
            "components": dict(getattr(candidate, "reversion_components", {}) or {}),
            "informational_only": True,
        },
        "technical_shadow_v2": dict(
            getattr(candidate, "technical_shadow_v2", {}) or {}
        ),
        "technical_buy_shadow_v3": dict(
            getattr(candidate, "technical_buy_shadow_v3", {}) or {}
        ),
        "technical_buy_shadow_v3_protocol": {
            "cohort": "prospective_daily_radar",
            "target_horizon_days": 20,
            "benchmark": "same_date_eligible_universe_median",
            "promotion_eligible": False,
            "affects_radar_ranking": False,
            "affects_analysis": False,
            "affects_execution": False,
        },
        "final_score": candidate.final_score,
        "conviction": candidate.conviction,
        "edge": edge.raw if edge else None,
        "edge_label": _enum_value(edge.label) if edge else "",
        "edge_vs": edge.vs_ticker if edge else "",
        "rr": asym.risk_reward if asym else None,
        "stop_loss_pct": asym.stop_loss_pct if asym else None,
        "asymmetry_ratio": asym.asymmetry_ratio if asym else None,
        "technical_data_source_mode": candidate.technical_candle_source_mode,
        "technical_has_reconstructed_candles": candidate.technical_has_reconstructed_candles,
        "technical_candle_sources": list(candidate.technical_candle_sources or ()),
        "technical_candle_source_counts": dict(candidate.technical_candle_source_counts or {}),
        "why_not_now": candidate.why_not_now,
        "action_concreta": candidate.action_concreta,
        "alerts": list(candidate.alerts or []),
        "shadow_alignment": getattr(candidate, "shadow_alignment", None),
        "shadow_expected_return_20": getattr(candidate, "shadow_expected_return_20", None),
        "shadow_probability_up_20": getattr(candidate, "shadow_probability_up_20", None),
        "shadow_action": getattr(candidate, "shadow_action", None),
    }
    sentiment_context = getattr(candidate, "sentiment_context", None)
    if sentiment_context is not None and hasattr(sentiment_context, "to_layers_payload"):
        payload["sentiment_context"] = sentiment_context.to_layers_payload()
    return payload


def _radar_decision_type(candidate) -> str:
    status = _enum_value(candidate.status).lower()
    trade_type = _enum_value(candidate.trade_type).lower()
    return f"radar_{status}_{trade_type}".strip("_")


def _radar_is_executable(candidate) -> bool:
    return candidate.status in {
        CandidateStatus.COMPRABLE_AHORA,
        CandidateStatus.COMPRA_HABILITADA,
        CandidateStatus.SWAP_CANDIDATO,
    }


async def _save_radar_candidates(
    cfg,
    report,
    macro_snap,
    macro_regime,
    *,
    portfolio_total_ars: float,
    owner_chat_id: int | None = None,
    run_id: str | None = None,
    run_intent: str = "scheduled_context",
) -> list[int]:
    """
    Persiste señales del radar como ideas teóricas auditables.
    No representa ejecución real ni modifica el portfolio.
    """
    candidates = [
        c for c in (getattr(report, "candidates", []) or [])
        if c.status not in {CandidateStatus.EXTERNO, CandidateStatus.DESCARTAR}
    ]
    if not candidates:
        return []

    db = PortfolioDatabase(cfg.database.url)
    saved_ids: list[int] = []
    await db.connect()
    try:
        pool = await db.get_pool()
        async with pool.acquire() as conn:
            await ensure_decision_audit_scope_columns(conn)
            for candidate in candidates:
                ticker = str(candidate.ticker or "").upper().strip()
                if not ticker:
                    continue

                exists = await conn.fetchval(
                    """
                    SELECT 1
                    FROM decision_log
                    WHERE ticker = $1
                      AND decision = 'BUY'
                      AND decision_date = (NOW() AT TIME ZONE 'America/Argentina/Buenos_Aires')::date
                      AND COALESCE(owner_chat_id, 0) = COALESCE($2::bigint, 0)
                      AND COALESCE(source, layers->>'source') = 'radar'
                      AND COALESCE(run_intent, 'scheduled_context') = $3
                    LIMIT 1
                    """,
                    ticker,
                    owner_chat_id,
                    run_intent,
                )
                if exists:
                    logger.info("Dedup radar: BUY %s ya existe hoy - skip", ticker)
                    continue

                asym = candidate.asymmetry
                stop_loss_pct = -abs(float(asym.stop_loss_pct)) if asym else None
                rr_ratio = float(asym.risk_reward) if asym and asym.risk_reward else None
                target_pct = (
                    abs(float(asym.stop_loss_pct)) * rr_ratio
                    if asym and rr_ratio and rr_ratio > 0 else None
                )
                theoretical_amount = (
                    float(portfolio_total_ars or 0.0) * float(candidate.sizing_suggested or 0.0)
                )
                is_executable = _radar_is_executable(candidate)
                status = "THEORETICAL" if is_executable else "BLOCKED"
                decision_type = _radar_decision_type(candidate)
                audit_scope = classify_decision_audit_scope(
                    source="radar",
                    status=status,
                    decision_type=decision_type,
                    decided_at=datetime.now(timezone.utc),
                    run_intent=run_intent,
                )
                block_reason = "" if is_executable else (
                    candidate.why_not_now
                    or candidate.action_concreta
                    or _enum_value(candidate.status)
                )
                row = await conn.fetchrow(
                    """
                    INSERT INTO decision_log (
                        owner_chat_id,
                        decided_at,
                        ticker,
                        decision,
                        final_score,
                        confidence,
                        layers,
                        price_at_decision,
                        vix_at_decision,
                        regime,
                        size_pct,
                        stop_loss_pct,
                        target_pct,
                        horizon_days,
                        rr_ratio,
                        decision_type,
                        source,
                        status,
                        block_reason,
                        theoretical_amount_ars,
                        executed_amount_ars,
                        is_executable,
                        was_blocked,
                        run_id,
                        run_intent,
                        decision_stage,
                        metric_scope,
                        is_primary_metric
                    )
                    VALUES (
                        $1,
                        $2, $3, 'BUY', $4, $5,
                        $6::jsonb,
                        $7, $8, $9,
                        $10, $11, $12, $13, $14,
                        $15, 'radar', $16, $17,
                        $18, 0.0, $19, $20,
                        $21::uuid, $22, $23, $24, $25
                    )
                    ON CONFLICT DO NOTHING
                    RETURNING id
                    """,
                    owner_chat_id,
                    datetime.now(timezone.utc),
                    ticker,
                    float(candidate.final_score or 0.0),
                    float(candidate.conviction or 0.0),
                    json.dumps(_radar_candidate_layers(candidate)),
                    float(candidate.price_usd) if candidate.price_usd and candidate.price_usd > 0 else None,
                    float(getattr(macro_snap, "vix", 0.0) or 0.0),
                    str(macro_regime),
                    float(candidate.sizing_suggested or 0.0),
                    stop_loss_pct,
                    target_pct,
                    20,
                    rr_ratio,
                    decision_type,
                    status,
                    block_reason,
                    theoretical_amount,
                    bool(is_executable),
                    bool(not is_executable),
                    run_id_to_db(run_id),
                    audit_scope["run_intent"],
                    audit_scope["decision_stage"],
                    audit_scope["metric_scope"],
                    audit_scope["is_primary_metric"],
                )
                if row:
                    saved_ids.append(int(row["id"]))
        logger.info("Radar persistido: %s señales auditables", len(saved_ids))
    except Exception as exc:
        logger.error("No se pudieron persistir señales del radar: %s", exc, exc_info=True)
    finally:
        try:
            await db.close()
        except Exception:
            pass
    return saved_ids


async def _save_radar_discovery_snapshot(
    cfg,
    *,
    run_id: str,
    owner_chat_id: int | None,
    report,
    universe: list[str],
    history_frames: dict,
    asset_types: dict[str, str],
    portfolio_tickers: list[str],
    selected_tickers: list[str],
    min_score: float,
    min_rr: float,
    top_n: int,
    period: str,
    manual_event_risk_by_ticker: dict[str, str] | None = None,
    no_sentiment: bool = False,
) -> dict:
    observations = build_discovery_observations(
        report,
        universe=universe,
        history_frames=history_frames,
        asset_types=asset_types,
        portfolio_tickers=portfolio_tickers,
        selected_tickers=selected_tickers,
        min_score=min_score,
        min_rr=min_rr,
        manual_event_risk_by_ticker=manual_event_risk_by_ticker,
    )
    db = PortfolioDatabase(cfg.database.url)
    await db.connect()
    try:
        pool = await db.get_pool()
        store = RadarDiscoveryStore(pool)
        return await store.save_snapshot(
            run_id=run_id,
            owner_chat_id=owner_chat_id,
            captured_at=report.generated_at,
            scoring_version=discovery_scoring_version(
                period=period,
                min_score=min_score,
                min_rr=min_rr,
                operational_top_n=top_n,
                no_sentiment=no_sentiment,
            ),
            observations=observations,
            parameters={
                "period": period,
                "min_score": float(min_score),
                "min_rr": float(min_rr),
                "operational_top_n": int(top_n),
                "no_sentiment": bool(no_sentiment),
                "ranking_scope": "full_universe_including_portfolio",
                "outcome_horizons_sessions": [5, 10, 20, 40],
                "setup_shadow_version": RADAR_SETUP_SHADOW_VERSION,
                "setup_trigger_window_sessions": RADAR_SETUP_TRIGGER_WINDOW_SESSIONS,
                "affects_radar_ranking": False,
                "affects_analysis": False,
                "affects_execution": False,
            },
        )
    finally:
        await db.close()


async def _capture_radar_discovery(
    cfg,
    *,
    run_id: str,
    owner_chat_id: int | None,
    operational_report,
    discovery_universe: list[str],
    discovery_assets: list[dict],
    operational_history_frames: dict,
    operational_sentiment_contexts: dict,
    operational_shadow_contexts: dict,
    portfolio_positions: list[dict],
    portfolio_tickers: list[str],
    portfolio_scores: dict[str, float],
    macro_snap,
    macro_regime,
    manual_event_blocklist: dict[str, str],
    available_cash_ars: float,
    period: str,
    no_sentiment: bool,
    min_score: float,
    min_rr: float,
    top_n: int,
) -> dict:
    """Run the isolated full-universe capture after operational work finishes."""
    all_history_frames = dict(operational_history_frames)
    missing_assets = [
        asset
        for asset in discovery_assets
        if asset["ticker"] not in all_history_frames
    ]
    if missing_assets:
        all_history_frames.update(await _load_cocos_history_frames(cfg, missing_assets))
    discovery_asset_types = {
        asset["ticker"]: asset.get("asset_type") or "UNKNOWN"
        for asset in discovery_assets
    }

    discovery_sentiment_contexts = dict(operational_sentiment_contexts)
    try:
        db_sentiment = PortfolioDatabase(cfg.database.url)
        await db_sentiment.connect()
        try:
            pool = await db_sentiment.get_pool()
            if pool:
                async with pool.acquire() as conn:
                    discovery_sentiment_contexts = await load_sentiment_contexts(
                        conn,
                        discovery_universe,
                    )
        finally:
            await db_sentiment.close()
    except Exception as exc:
        logger.debug(
            "Radar Discovery: sentiment completo no disponible; uso contexto operativo: %s",
            exc,
        )

    discovery_shadow_contexts = dict(operational_shadow_contexts)
    try:
        discovery_shadow_contexts = await _load_latest_shadow_contexts(
            cfg,
            discovery_universe,
            owner_chat_id=owner_chat_id,
        )
    except Exception as exc:
        logger.warning(
            "Radar Discovery: shadow completo no disponible; uso contexto operativo: %s",
            exc,
        )

    logger.info(
        "Radar Discovery Ledger: evaluando universo completo=%s con cartera incluida",
        len(discovery_universe),
    )
    discovery_report = run_opportunity_analysis(
        universe=discovery_universe,
        portfolio_positions=portfolio_positions,
        macro_snap=macro_snap,
        macro_regime=macro_regime,
        period=period,
        no_sentiment=no_sentiment,
        portfolio_scores=portfolio_scores,
        max_candidates=max(len(discovery_universe), 1),
        min_score=min_score,
        min_rr=min_rr,
        exclude_portfolio=False,
        history_frames=all_history_frames,
        asset_types=discovery_asset_types,
        available_cash_ars=available_cash_ars,
        sentiment_contexts=discovery_sentiment_contexts,
        shadow_contexts=discovery_shadow_contexts,
        capture_discovery=True,
    )
    shadow_history_frames = await _load_cocos_history_frames(
        cfg,
        discovery_assets,
        limit=260,
        volume_overlay_source="TRADINGVIEW_BYMA",
        volume_overlay_max_close_difference=0.05,
    )
    selected_tickers = [
        str(candidate.ticker).upper()
        for candidate in (getattr(operational_report, "candidates", []) or [])
        if candidate.status not in {CandidateStatus.EXTERNO, CandidateStatus.DESCARTAR}
    ]
    return await _save_radar_discovery_snapshot(
        cfg,
        run_id=run_id,
        owner_chat_id=owner_chat_id,
        report=discovery_report,
        universe=discovery_universe,
        history_frames=shadow_history_frames,
        asset_types=discovery_asset_types,
        portfolio_tickers=portfolio_tickers,
        selected_tickers=selected_tickers,
        min_score=min_score,
        min_rr=min_rr,
        top_n=top_n,
        period=period,
        manual_event_risk_by_ticker=manual_event_blocklist,
        no_sentiment=no_sentiment,
    )


async def main(
    universe_override:  list[str],
    period:             str,
    no_telegram:        bool,
    no_sentiment:       bool,
    max_candidates:     int,
    min_score:          float = 0.0,
    min_rr:             float = 0.0,
    exclude_portfolio:  bool = True,
    owner_chat_id:      int | None = None,
    run_intent:         str = "scheduled_context",
    persist:            bool = True,
    capture_discovery:  bool = False,
):
    cfg      = get_config()
    notifier = TelegramNotifier(cfg.scraper.telegram_bot_token, cfg.scraper.telegram_chat_id)
    radar_run_id = str(uuid4())

    # ── 1. Portfolio actual ────────────────────────────────────────────────────
    positions, total_ars, cash_ars = await _load_portfolio(
        cfg,
        owner_chat_id=owner_chat_id,
    )
    portfolio_tickers = [p.get("ticker", "").upper() for p in positions]
    logger.info(f"Portfolio actual: {portfolio_tickers} | ${total_ars:,.0f} ARS")

    # Scores del pipeline de cartera (para comparación)
    portfolio_scores = await _load_portfolio_scores(
        cfg,
        portfolio_tickers,
        owner_chat_id=owner_chat_id,
    )
    if portfolio_scores:
        logger.info(f"Scores cargados para {list(portfolio_scores.keys())}")

    # ── 2. Universo ────────────────────────────────────────────────────────────
    raw_cocos_assets = await _load_cocos_universe_assets(cfg)
    cocos_assets, invalid_universe_tickers = _filter_operable_cocos_assets(
        raw_cocos_assets
    )
    if invalid_universe_tickers:
        logger.warning(
            "Universo Cocos: descartados simbolos no operables: %s",
            ", ".join(invalid_universe_tickers),
        )
    assets_by_ticker = {asset["ticker"]: asset for asset in cocos_assets}

    if universe_override:
        universe = [t.upper() for t in universe_override]
        universe_assets = [
            assets_by_ticker[ticker]
            for ticker in universe
            if ticker in assets_by_ticker
        ]
        logger.info(f"Universo manual: {universe}")
    else:
        universe_assets = cocos_assets
        universe = [asset["ticker"] for asset in universe_assets] or COCOS_UNIVERSE_DEFAULT
        logger.info(f"Universo Cocos DB: {len(universe)} tickers")

    portfolio_asset_types = {
        str(position.get("ticker") or "").upper(): (
            str(position.get("asset_type")).upper()
            if position.get("asset_type") else None
        )
        for position in positions
        if position.get("ticker")
    }
    discovery_universe = list(dict.fromkeys([
        *universe,
        *portfolio_tickers,
        *sorted(BENCHMARK_TICKERS),
    ]))
    discovery_assets = [
        assets_by_ticker.get(ticker, {
            "ticker": ticker,
            "asset_type": portfolio_asset_types.get(ticker),
        })
        for ticker in discovery_universe
    ]

    discovery_capture_enabled = (
        RADAR_DISCOVERY_LEDGER_ENABLED
        and capture_discovery
        and persist
        and run_intent == "scheduled_context"
        and is_regular_market_session()
    )

    # Excluir lo que ya tenemos en cartera (por defecto siempre, a menos que --include-portfolio)
    if exclude_portfolio:
        universe_filtered = [t for t in universe if t.upper() not in set(portfolio_tickers)]
        logger.info(f"Universo final: {len(universe_filtered)} tickers (excluidos {len(portfolio_tickers)} de cartera)")
    else:
        universe_filtered = universe
        logger.info(f"Universo final: {len(universe_filtered)} tickers (portfolio incluido)")

    filtered_assets = [
        asset
        for asset in universe_assets
        if asset["ticker"] in set(universe_filtered)
    ]
    asset_types = {
        asset["ticker"]: asset.get("asset_type", "UNKNOWN")
        for asset in filtered_assets
    }
    history_frames = await _load_cocos_history_frames(cfg, filtered_assets)
    logger.info(
        "Historial Cocos disponible para oportunidades: %s/%s tickers",
        len(history_frames),
        len(universe_filtered),
    )

    # ── 3. Macro ───────────────────────────────────────────────────────────────
    sentiment_contexts = {}
    try:
        db_sent = PortfolioDatabase(cfg.database.url)
        await db_sent.connect()
        pool_sent = await db_sent.get_pool()
        if pool_sent:
            async with pool_sent.acquire() as conn:
                sentiment_contexts = await load_sentiment_contexts(
                    conn,
                    universe_filtered,
                )
        await db_sent.close()
        active_contexts = [
            ticker for ticker, ctx in sentiment_contexts.items()
            if ticker != "MACRO" and getattr(ctx, "active", False)
        ]
        if active_contexts:
            logger.info(
                "Sentiment contextual radar disponible para %s",
                active_contexts[:20],
            )
    except Exception as exc:
        logger.debug("Sentiment contextual radar no disponible: %s", exc)

    shadow_contexts = {}
    try:
        shadow_contexts = await _load_latest_shadow_contexts(
            cfg,
            universe_filtered,
            owner_chat_id=owner_chat_id,
        )
        if shadow_contexts:
            logger.info(
                "Shadow contextual radar disponible para %s/%s tickers",
                len(shadow_contexts),
                len(universe_filtered),
            )
    except Exception as exc:
        logger.warning("Shadow contextual radar no disponible: %s", exc)

    logger.info("Descargando macro...")
    macro_snap   = fetch_macro()
    macro_regime = get_macro_regime(macro_snap)
    logger.info(f"Régimen: {macro_regime}")

    # ── 4. Pipeline de oportunidades ──────────────────────────────────────────
    logger.info("Ejecutando análisis de oportunidades...")
    report = run_opportunity_analysis(
        universe            = universe_filtered,
        portfolio_positions = positions,
        macro_snap          = macro_snap,
        macro_regime        = macro_regime,
        period              = period,
        no_sentiment        = no_sentiment,
        portfolio_scores    = portfolio_scores,
        max_candidates      = max_candidates,
        min_score           = min_score,
        min_rr              = min_rr,
        exclude_portfolio   = exclude_portfolio,
        history_frames      = history_frames,
        asset_types          = asset_types,
        available_cash_ars  = cash_ars,
        sentiment_contexts   = sentiment_contexts,
        shadow_contexts      = shadow_contexts,
    )
    radar_outcome_contexts = await _load_latest_radar_outcomes(
        cfg,
        [candidate.ticker for candidate in report.candidates],
        owner_chat_id=owner_chat_id,
    )
    attached_outcomes = _attach_latest_radar_outcomes(report, radar_outcome_contexts)
    logger.info("Radar: devoluciones históricas adjuntadas=%s", attached_outcomes)

    manual_market_events: list[ManualMarketEvent] = []
    manual_event_blocklist: dict[str, str] = {}
    try:
        manual_market_events = await _load_active_manual_market_events(cfg)
        manual_event_blocklist = active_event_risk_by_ticker(manual_market_events)
        changed = _apply_manual_event_risk_to_report(report, manual_event_blocklist)
        if manual_market_events:
            logger.warning(
                "Radar: eventos manuales activos=%s; candidatos degradados=%s",
                [event.title for event in manual_market_events],
                changed,
            )
    except Exception as exc:
        logger.warning("Radar: no se pudieron cargar eventos manuales; sigo sin guard: %s", exc)

    # ── 5. Render ──────────────────────────────────────────────────────────────
    effective_run_intent = run_intent
    if persist and not is_regular_market_session():
        effective_run_intent = "exploratory"
        logger.info(
            "Radar fuera de rueda: se persiste como exploratory/debug, no como radar_audit operativo"
        )

    if persist:
        await _save_radar_candidates(
            cfg,
            report,
            macro_snap,
            macro_regime,
            portfolio_total_ars=total_ars,
            owner_chat_id=owner_chat_id,
            run_id=radar_run_id,
            run_intent=effective_run_intent,
        )
    else:
        logger.info("Radar no persistido por --no-persist")

    output = render_opportunity_report(
        report,
        portfolio_total_ars=total_ars,
        market_session_open=is_regular_market_session(),
    )
    event_lines = render_manual_market_events_html(manual_market_events)
    if event_lines:
        output = "\n".join(event_lines + ["", output])
    print(output)

    if not no_telegram and cfg.scraper.telegram_enabled:
        logger.info("Enviando a Telegram...")
        notifier.send_raw(output)
        logger.info("Reporte de oportunidades enviado")
    else:
        logger.info("Telegram omitido")

    if discovery_capture_enabled:
        try:
            discovery_result = await _capture_radar_discovery(
                cfg,
                run_id=radar_run_id,
                owner_chat_id=owner_chat_id,
                operational_report=report,
                discovery_universe=discovery_universe,
                discovery_assets=discovery_assets,
                operational_history_frames=history_frames,
                operational_sentiment_contexts=sentiment_contexts,
                operational_shadow_contexts=shadow_contexts,
                portfolio_positions=positions,
                portfolio_tickers=portfolio_tickers,
                portfolio_scores=portfolio_scores,
                macro_snap=macro_snap,
                macro_regime=macro_regime,
                manual_event_blocklist=manual_event_blocklist,
                available_cash_ars=cash_ars,
                period=period,
                no_sentiment=no_sentiment,
                min_score=min_score,
                min_rr=min_rr,
                top_n=max_candidates,
            )
            logger.info("Radar Discovery Ledger persistido: %s", discovery_result)
        except Exception as exc:
            logger.error(
                "Radar Discovery Ledger fallo sin afectar top %s: %s",
                max_candidates,
                exc,
                exc_info=True,
            )


if __name__ == "__main__":
    p = argparse.ArgumentParser(description="Radar de oportunidades — Cocos Copilot")
    p.add_argument("--universe",     nargs="+", default=[],
                   help="Lista de tickers a evaluar (default: universo Cocos completo)")
    p.add_argument("--period",       default="1y",
                   choices=["3mo", "6mo", "1y", "2y"],
                   help="Período de historia de precios (default: 1y)")
    p.add_argument("--no-telegram",  action="store_true",
                   help="No enviar a Telegram")
    p.add_argument("--no-sentiment", action="store_true",
                   help="Omitir análisis de noticias RSS (más rápido)")
    p.add_argument("--max",              type=int,   default=8,   dest="max_candidates",
                   help="Máximo de candidatos en el reporte (default: 8)")
    p.add_argument("--top",              type=int,   default=0,
                   help="Alias de --max: devolver solo los N mejores setups")
    p.add_argument("--min-score",        type=float, default=0.0, dest="min_score",
                   help="Score mínimo para aparecer en el reporte (ej: 0.15)")
    p.add_argument("--min-rr",           type=float, default=0.0, dest="min_rr",
                   help="R/R mínimo para aparecer en el reporte (ej: 1.5)")
    p.add_argument("--include-portfolio",action="store_true",
                   help="Incluir tickers del portfolio en el análisis (default: excluidos)")
    p.add_argument("--owner-chat-id", type=int, default=None)
    p.add_argument(
        "--run-intent",
        choices=["scheduled_context", "exploratory"],
        default="scheduled_context",
        help="Alcance auditable para decision_log (default: scheduled_context)",
    )
    p.add_argument(
        "--no-persist",
        action="store_true",
        help="No guardar ideas del radar en decision_log",
    )
    p.add_argument(
        "--capture-discovery",
        action="store_true",
        help="Solicita la captura full-universe; tambien requiere el feature flag activo.",
    )
    args = p.parse_args()

    # --top es alias de --max
    max_c = args.top if args.top > 0 else args.max_candidates

    asyncio.run(main(
        universe_override  = args.universe,
        period             = args.period,
        no_telegram        = args.no_telegram,
        no_sentiment       = args.no_sentiment,
        max_candidates     = max_c,
        min_score          = args.min_score,
        min_rr             = args.min_rr,
        exclude_portfolio  = not args.include_portfolio,
        owner_chat_id      = args.owner_chat_id,
        run_intent         = args.run_intent,
        persist            = not args.no_persist,
        capture_discovery  = args.capture_discovery,
    ))
