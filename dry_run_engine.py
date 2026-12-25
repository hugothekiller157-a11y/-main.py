
"""
AutoTrader IA 5.8.0 — DRY-RUN isolado.

- Consulta somente dados publicos da Kraken.
- Nao utiliza credenciais privadas.
- Nao envia, altera ou cancela ordens.
- Registra intencoes em tabela separada.
- Retorna diagnostico detalhado de cada estrategia.
"""

import os
import json
import math
import hmac
import logging
from datetime import datetime, timezone
from typing import Optional

import ccxt
from fastapi import APIRouter, Header, HTTPException
from psycopg import connect
from psycopg.rows import dict_row

from adaptive_engine_580 import EngineConfig, adaptive_decision

logger = logging.getLogger("AutoTraderIA.DRY_RUN")
router = APIRouter(tags=["DRY-RUN"])

DATABASE_URL = os.getenv("DATABASE_URL", "")
TIMEFRAME = os.getenv("TIMEFRAME", "15m")
FEE_RATE = max(0.0, float(os.getenv("FEE_PERCENT", "0.0026")))

DRY_RUN_MAX_ORDER_USD = min(
    2.0,
    max(0.25, float(os.getenv("DRY_RUN_MAX_ORDER_USD", "2.0")))
)

ASSETS = ("BTC", "ETH", "ADA", "SOL")

# Cliente publico, sem API key ou secret.
public_exchange = ccxt.kraken({
    "enableRateLimit": True,
    "timeout": 20000
})


def now_iso():
    return datetime.now(timezone.utc).isoformat()


def require_token(token: Optional[str]):
    """
    Consulta APP_TOKEN diretamente do ambiente em cada requisicao.
    Nao registra nem retorna o token em logs ou respostas.
    """

    expected_token = os.getenv("APP_TOKEN", "").strip()
    received_token = (token or "").strip()

    if not expected_token:
        raise HTTPException(
            503,
            "APP_TOKEN nao configurado no Render."
        )

    if not received_token:
        raise HTTPException(
            401,
            "Cabecalho X-App-Token ausente."
        )

    if not hmac.compare_digest(
        received_token,
        expected_token
    ):
        raise HTTPException(
            401,
            "APP_TOKEN invalido."
        )


def safe_json(value):
    """Remove valores nao finitos para compatibilidade com JSON e JSONB."""

    if isinstance(value, float):
        return value if math.isfinite(value) else None

    if isinstance(value, dict):
        return {
            str(key): safe_json(item)
            for key, item in value.items()
        }

    if isinstance(value, (list, tuple)):
        return [safe_json(item) for item in value]

    return value


def diagnostic_summary(decision):
    """
    Extrai diagnosticos do motor adaptativo sem alterar
    os criterios de aprovacao ou os sinais.

    Omite curvas de patrimonio e listas extensas de trades
    para manter a resposta e o armazenamento mais leves.
    """

    if not isinstance(decision, dict):
        return {}

    evaluation = decision.get("evaluation")

    if not isinstance(evaluation, dict):
        evaluation = {}

    strategies_data = evaluation.get("strategies", {})

    if not isinstance(strategies_data, dict):
        strategies_data = {}

    metric_keys = (
        "approved",
        "reason",
        "total_trades",
        "positive_folds",
        "folds_with_trades",
        "total_return_pct",
        "max_drawdown_pct",
        "max_fold_drawdown_pct",
        "expectancy",
        "profit_factor",
        "drawdown_method",
        "parameter_optimization"
    )

    strategy_diagnostics = {}

    for strategy_name, strategy_data in strategies_data.items():
        if not isinstance(strategy_data, dict):
            continue

        summary = {
            key: strategy_data.get(key)
            for key in metric_keys
            if key in strategy_data
        }

        # Mantem os resultados individuais dos folds.
        # Nao inclui equity_curve ou listas completas de trades.
        folds = strategy_data.get("folds")

        if isinstance(folds, list):
            summary["folds"] = safe_json(folds)
        else:
            summary["folds"] = []

        strategy_diagnostics[str(strategy_name)] = summary

    evaluation_summary = {
        "approved": evaluation.get("approved"),
        "reason": evaluation.get("reason"),
        "best_strategy": evaluation.get("best_strategy"),
        "validation": safe_json(
            evaluation.get("validation")
        ),
        "strategies": strategy_diagnostics
    }

    return safe_json({
        "approved": decision.get("approved"),
        "decision": decision.get("decision"),
        "reason": decision.get("reason"),
        "strategy": decision.get("strategy"),
        "confidence": decision.get("confidence"),
        "regime": decision.get("regime"),
        "evaluation": evaluation_summary
    })


def db_connection():
    database_url = os.getenv("DATABASE_URL", "").strip()

    if not database_url:
        raise HTTPException(
            503,
            "DATABASE_URL nao configurada."
        )

    return connect(
        database_url,
        row_factory=dict_row
    )


def initialize_dry_run_database():
    """Cria somente a tabela de ordens simuladas."""

    with db_connection() as conn:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS dry_run_orders (
                id BIGSERIAL PRIMARY KEY,
                asset TEXT NOT NULL,
                symbol TEXT NOT NULL,
                side TEXT NOT NULL,
                strategy TEXT,
                regime TEXT,
                requested_usd DOUBLE PRECISION NOT NULL,
                estimated_quantity DOUBLE PRECISION NOT NULL,
                reference_price DOUBLE PRECISION NOT NULL,
                estimated_fee_usd DOUBLE PRECISION NOT NULL,
                signal_time BIGINT NOT NULL,
                status TEXT NOT NULL DEFAULT 'SIMULATED_INTENT',
                report JSONB NOT NULL,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                UNIQUE(asset, signal_time, side)
            )
        """)

        conn.execute("""
            CREATE INDEX IF NOT EXISTS idx_dry_run_orders_created
            ON dry_run_orders(created_at DESC)
        """)


def fetch_closed_candles(asset):
    rows = public_exchange.fetch_ohlcv(
        f"{asset}/USD",
        timeframe=TIMEFRAME,
        limit=500
    )

    # Descarta o candle ainda aberto.
    if len(rows) > 1:
        rows = rows[:-1]

    return [
        {
            "time": int(row[0] / 1000),
            "open": float(row[1]),
            "high": float(row[2]),
            "low": float(row[3]),
            "close": float(row[4]),
            "volume": float(row[5])
        }
        for row in rows
    ]


def fetch_reference_price(asset, side):
    ticker = public_exchange.fetch_ticker(f"{asset}/USD")

    if side == "COMPRA":
        candidate = ticker.get("ask")
    else:
        candidate = ticker.get("bid")

    if candidate is None:
        candidate = ticker.get("last")

    price = float(candidate or 0)

    if not math.isfinite(price) or price <= 0:
        raise RuntimeError("Preco publico invalido.")

    return price


@router.get("/api/dry-run/status")
def dry_run_status(
    x_app_token: Optional[str] = Header(
        default=None,
        alias="X-App-Token"
    )
):
    require_token(x_app_token)

    with db_connection() as conn:
        count = conn.execute("""
            SELECT COUNT(*) AS total
            FROM dry_run_orders
        """).fetchone()["total"]

        recent = conn.execute("""
            SELECT id, asset, symbol, side, strategy, regime,
                   requested_usd, estimated_quantity,
                   reference_price, estimated_fee_usd,
                   signal_time, status, created_at
            FROM dry_run_orders
            ORDER BY id DESC
            LIMIT 10
        """).fetchall()

    return {
        "app_version": "5.8.0",
        "mode": "DRY_RUN",
        "status": "ACTIVE",
        "orders_enabled": False,
        "private_api_used": False,
        "max_order_usd": DRY_RUN_MAX_ORDER_USD,
        "fee_rate": FEE_RATE,
        "total_simulated_intents": count,
        "recent_orders": recent,
        "time": now_iso()
    }


@router.post("/api/dry-run/scan")
def dry_run_scan(
    x_app_token: Optional[str] = Header(
        default=None,
        alias="X-App-Token"
    )
):
    require_token(x_app_token)

    results = []
    created = 0

    config = EngineConfig(
        fee_rate=FEE_RATE
    )

    for asset in ASSETS:
        try:
            candles = fetch_closed_candles(asset)

            if len(candles) < 200:
                results.append({
                    "asset": asset,
                    "status": "SKIPPED",
                    "reason": "candles_insuficientes",
                    "candles_received": len(candles),
                    "minimum_required": 200
                })
                continue

            decision = adaptive_decision(
                candles,
                config
            )

            # Diagnostico detalhado, inclusive para estrategias rejeitadas.
            diagnostics = diagnostic_summary(decision)

            side = str(
                decision.get("decision", "NEUTRO")
            ).upper()

            # Exige aprovacao do motor adaptativo.
            if not decision.get("approved"):
                results.append({
                    "asset": asset,
                    "status": "NOT_APPROVED",
                    "decision": side,
                    "reason": decision.get(
                        "reason",
                        "estrategia_nao_aprovada"
                    ),
                    "diagnostics": diagnostics
                })
                continue

            # Aprovacao historica nao significa sinal atual.
            if side not in ("COMPRA", "VENDA"):
                results.append({
                    "asset": asset,
                    "status": "NO_SIGNAL",
                    "decision": side or "NEUTRO",
                    "reason": decision.get(
                        "reason",
                        "sem_sinal_atual"
                    ),
                    "diagnostics": diagnostics
                })
                continue

            price = fetch_reference_price(asset, side)

            amount_usd = DRY_RUN_MAX_ORDER_USD
            quantity = amount_usd / price
            fee = amount_usd * FEE_RATE

            signal_time = candles[-1]["time"]

            # Persiste o diagnostico resumido, sem curvas extensas.
            report_json = json.dumps(
                diagnostics,
                ensure_ascii=False,
                allow_nan=False,
                default=str
            )

            regime_data = decision.get("regime")

            if isinstance(regime_data, dict):
                regime_name = regime_data.get("regime")
            else:
                regime_name = str(regime_data or "")

            with db_connection() as conn:
                row = conn.execute("""
                    INSERT INTO dry_run_orders(
                        asset,
                        symbol,
                        side,
                        strategy,
                        regime,
                        requested_usd,
                        estimated_quantity,
                        reference_price,
                        estimated_fee_usd,
                        signal_time,
                        status,
                        report
                    )
                    VALUES(
                        %s, %s, %s, %s, %s,
                        %s, %s, %s, %s, %s,
                        'SIMULATED_INTENT',
                        %s::jsonb
                    )
                    ON CONFLICT(asset, signal_time, side)
                    DO NOTHING
                    RETURNING id
                """, (
                    asset,
                    f"{asset}/USD",
                    side,
                    decision.get("strategy"),
                    regime_name,
                    amount_usd,
                    quantity,
                    price,
                    fee,
                    signal_time,
                    report_json
                )).fetchone()

            if row:
                created += 1

                results.append({
                    "asset": asset,
                    "status": "SIMULATED_INTENT_CREATED",
                    "order_id": row["id"],
                    "side": side,
                    "requested_usd": round(amount_usd, 6),
                    "estimated_quantity": quantity,
                    "reference_price": price,
                    "estimated_fee_usd": round(fee, 8),
                    "diagnostics": diagnostics,
                    "message": (
                        "Simulacao registrada. "
                        "Nenhuma ordem enviada."
                    )
                })

            else:
                results.append({
                    "asset": asset,
                    "status": "ALREADY_RECORDED",
                    "reason": "sinal_deste_candle_ja_registrado",
                    "diagnostics": diagnostics
                })

        except Exception as exc:
            logger.exception(
                "Falha DRY-RUN para %s",
                asset
            )

            results.append({
                "asset": asset,
                "status": "ERROR",
                "reason": str(exc)
            })

    return {
        "mode": "DRY_RUN",
        "status": "SCAN_COMPLETE",
        "orders_enabled": False,
        "private_api_used": False,
        "new_simulated_intents": created,
        "results": results,
        "time": now_iso(),
        "warning": "Nenhuma ordem real foi enviada."
    }


@router.get("/api/dry-run/history")
def dry_run_history(
    limit: int = 50,
    x_app_token: Optional[str] = Header(
        default=None,
        alias="X-App-Token"
    )
):
    require_token(x_app_token)

    limit = max(1, min(int(limit), 100))

    with db_connection() as conn:
        rows = conn.execute("""
            SELECT id, asset, symbol, side, strategy, regime,
                   requested_usd, estimated_quantity,
                   reference_price, estimated_fee_usd,
                   signal_time, status, created_at, report
            FROM dry_run_orders
            ORDER BY id DESC
            LIMIT %s
        """, (limit,)).fetchall()

    return {
        "mode": "DRY_RUN",
        "orders_enabled": False,
        "count": len(rows),
        "orders": rows,
        "time": now_iso()
    }
