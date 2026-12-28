"""
AutoTrader IA 5.9.0 — DRY-RUN isolado.

- Consulta somente dados publicos da Kraken.
- Nao utiliza credenciais privadas.
- Nao envia, altera ou cancela ordens.
- Mantem ordens, posicoes e execucoes em tabelas DRY-RUN separadas.
- Entradas pendentes sao contabilizadas na abertura do candle seguinte.
- Stop-loss/take-profit usam OHLC, com gaps conservadores e stop prioritario.
- Slippage adverso e taxas sao aplicados uma unica vez por execucao.
- Estado de scanner e sinais pendentes sao persistidos no banco.
- Nao habilita nem controla operacoes reais.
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

from adaptive_engine_590 import EngineConfig, adaptive_decision


logger = logging.getLogger("AutoTraderIA.DRY_RUN")
router = APIRouter(tags=["DRY-RUN"])

APP_VERSION = "5.9.0"
DATABASE_URL = os.getenv("DATABASE_URL", "")
TIMEFRAME = os.getenv("TIMEFRAME", "15m")

FEE_RATE = max(0.0, float(os.getenv("FEE_PERCENT", "0.0026")))
DRY_RUN_SLIPPAGE_RATE = min(
    0.01, max(0.0, float(os.getenv("DRY_RUN_SLIPPAGE_RATE", "0.0005")))
)
DRY_RUN_MAX_ORDER_USD = min(
    2.0, max(0.25, float(os.getenv("DRY_RUN_MAX_ORDER_USD", "2.0")))
)

STOP_LOSS_PCT = 0.02
TAKE_PROFIT_PCT = 0.04
MAX_QUOTE_AGE_SECONDS = 120
MAX_FUTURE_QUOTE_SECONDS = 30
ASSETS = ("BTC", "ETH", "ADA", "SOL")
CANDLE_LIMIT = 500
MIN_CANDLES = 200

public_exchange = ccxt.kraken({
    "enableRateLimit": True,
    "timeout": 20000
})


def now_iso():
    return datetime.now(timezone.utc).isoformat()


def finite_positive(value, field_name):
    try:
        number = float(value)
    except (TypeError, ValueError):
        raise ValueError(f"{field_name}_invalido")
    if not math.isfinite(number) or number <= 0:
        raise ValueError(f"{field_name}_invalido")
    return number


def require_token(token: Optional[str]):
    expected_token = os.getenv("APP_TOKEN", "").strip()
    received_token = (token or "").strip()
    if not expected_token:
        raise HTTPException(503, "APP_TOKEN nao configurado no Render.")
    if not received_token:
        raise HTTPException(401, "Cabecalho X-App-Token ausente.")
    if not hmac.compare_digest(received_token, expected_token):
        raise HTTPException(401, "APP_TOKEN invalido.")


def safe_json(value):
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    if isinstance(value, dict):
        return {str(k): safe_json(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [safe_json(v) for v in value]
    return value


def json_dump(value):
    return json.dumps(
        safe_json(value), ensure_ascii=False, allow_nan=False, default=str
    )


def diagnostic_summary(decision):
    if not isinstance(decision, dict):
        return {}
    evaluation = decision.get("evaluation")
    if not isinstance(evaluation, dict):
        evaluation = {}
    strategies_data = evaluation.get("strategies", {})
    if not isinstance(strategies_data, dict):
        strategies_data = {}

    metric_keys = (
        "approved", "reason", "total_trades", "positive_folds",
        "folds_with_trades", "total_return_pct", "max_drawdown_pct",
        "max_fold_drawdown_pct", "expectancy", "profit_factor",
        "drawdown_method", "parameter_optimization"
    )
    strategy_diagnostics = {}
    for strategy_name, strategy_data in strategies_data.items():
        if not isinstance(strategy_data, dict):
            continue
        summary = {
            key: strategy_data.get(key)
            for key in metric_keys if key in strategy_data
        }
        folds = strategy_data.get("folds")
        summary["folds"] = safe_json(folds) if isinstance(folds, list) else []
        strategy_diagnostics[str(strategy_name)] = summary

    return safe_json({
        "approved": decision.get("approved"),
        "decision": decision.get("decision"),
        "reason": decision.get("reason"),
        "strategy": decision.get("strategy"),
        "confidence": decision.get("confidence"),
        "regime": decision.get("regime"),
        "evaluation": {
            "approved": evaluation.get("approved"),
            "reason": evaluation.get("reason"),
            "best_strategy": evaluation.get("best_strategy"),
            "validation": safe_json(evaluation.get("validation")),
            "strategies": strategy_diagnostics
        }
    })


def db_connection():
    database_url = os.getenv("DATABASE_URL", "").strip()
    if not database_url:
        raise HTTPException(503, "DATABASE_URL nao configurada.")
    return connect(database_url, row_factory=dict_row)


def initialize_dry_run_database():
    """Migracoes aditivas; nao apaga tabelas nem historico existente."""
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
        conn.execute("""
            CREATE TABLE IF NOT EXISTS dry_run_positions (
                asset TEXT PRIMARY KEY,
                symbol TEXT NOT NULL,
                quantity DOUBLE PRECISION NOT NULL,
                entry_price DOUBLE PRECISION NOT NULL,
                cost_basis_usd DOUBLE PRECISION NOT NULL,
                entry_fee_usd DOUBLE PRECISION NOT NULL,
                opened_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                entry_order_id BIGINT NOT NULL
            )
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS dry_run_executions (
                id BIGSERIAL PRIMARY KEY,
                order_id BIGINT NOT NULL UNIQUE,
                asset TEXT NOT NULL,
                symbol TEXT NOT NULL,
                side TEXT NOT NULL,
                quantity DOUBLE PRECISION NOT NULL,
                execution_price DOUBLE PRECISION NOT NULL,
                notional_usd DOUBLE PRECISION NOT NULL,
                fee_usd DOUBLE PRECISION NOT NULL,
                slippage_rate DOUBLE PRECISION NOT NULL,
                realized_pnl_usd DOUBLE PRECISION,
                executed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
        """)
        conn.execute("""
            ALTER TABLE dry_run_positions
            ADD COLUMN IF NOT EXISTS stop_loss_price DOUBLE PRECISION
        """)
        conn.execute("""
            ALTER TABLE dry_run_positions
            ADD COLUMN IF NOT EXISTS take_profit_price DOUBLE PRECISION
        """)
        conn.execute("""
            ALTER TABLE dry_run_positions
            ADD COLUMN IF NOT EXISTS entry_candle_time BIGINT
        """)
        conn.execute("""
            ALTER TABLE dry_run_executions
            ADD COLUMN IF NOT EXISTS exit_reason TEXT
        """)
        conn.execute("""
            UPDATE dry_run_positions
            SET stop_loss_price = entry_price * (1.0 - %s),
                take_profit_price = entry_price * (1.0 + %s),
                updated_at = NOW()
            WHERE stop_loss_price IS NULL OR take_profit_price IS NULL
        """, (STOP_LOSS_PCT, TAKE_PROFIT_PCT))
        conn.execute("""
            CREATE INDEX IF NOT EXISTS idx_dry_run_executions_asset_time
            ON dry_run_executions(asset, executed_at DESC)
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS dry_run_pending_signals (
                id BIGSERIAL PRIMARY KEY,
                asset TEXT NOT NULL,
                side TEXT NOT NULL,
                strategy TEXT,
                regime TEXT,
                signal_time BIGINT NOT NULL,
                diagnostics JSONB NOT NULL DEFAULT '{}'::jsonb,
                status TEXT NOT NULL DEFAULT 'PENDING',
                next_candle_time BIGINT,
                execution_order_id BIGINT,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                UNIQUE(asset, signal_time, side)
            )
        """)
        conn.execute("""
            CREATE INDEX IF NOT EXISTS idx_dry_run_pending_status
            ON dry_run_pending_signals(status, asset, signal_time)
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS dry_run_scan_state (
                asset TEXT PRIMARY KEY,
                last_signal_time BIGINT,
                last_protection_time BIGINT,
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
        """)


def fetch_candle_data(asset):
    """Retorna candles fechados e candle corrente; o atual fornece apenas open."""
    rows = public_exchange.fetch_ohlcv(
        f"{asset}/USD", timeframe=TIMEFRAME, limit=CANDLE_LIMIT
    )
    if not rows or len(rows) < 2:
        raise ValueError("candles_insuficientes_ou_indisponiveis")

    normalized = []
    for row in rows:
        candle = {
            "time": int(row[0] / 1000),
            "open": finite_positive(row[1], "candle_open"),
            "high": finite_positive(row[2], "candle_high"),
            "low": finite_positive(row[3], "candle_low"),
            "close": finite_positive(row[4], "candle_close"),
            "volume": max(0.0, float(row[5] or 0.0))
        }
        if candle["high"] < candle["low"] or not (
            candle["low"] <= candle["open"] <= candle["high"]
            and candle["low"] <= candle["close"] <= candle["high"]
        ):
            raise ValueError("ohlc_inconsistente")
        normalized.append(candle)

    return normalized[:-1], normalized[-1]


def fetch_closed_candles(asset):
    closed, _ = fetch_candle_data(asset)
    return closed


def fetch_reference_price(asset, side):
    """Cotacao publica mantida apenas para compatibilidade/diagnostico."""
    if side not in ("COMPRA", "VENDA"):
        raise ValueError("lado_de_cotacao_invalido")
    ticker = public_exchange.fetch_ticker(f"{asset}/USD")
    candidate = ticker.get("ask") if side == "COMPRA" else ticker.get("bid")
    price = finite_positive(candidate, "preco_publico")
    ticker_timestamp = ticker.get("timestamp")
    if ticker_timestamp is None:
        raise ValueError("cotacao_sem_timestamp_execucao_bloqueada")
    timestamp_ms = finite_positive(ticker_timestamp, "timestamp_cotacao")
    quote_datetime = datetime.fromtimestamp(timestamp_ms / 1000, tz=timezone.utc)
    age_seconds = (datetime.now(timezone.utc) - quote_datetime).total_seconds()
    if age_seconds > MAX_QUOTE_AGE_SECONDS:
        raise ValueError("cotacao_publica_desatualizada")
    if age_seconds < -MAX_FUTURE_QUOTE_SECONDS:
        raise ValueError("timestamp_cotacao_invalido_no_futuro")
    return {
        "price": price,
        "price_time": quote_datetime.isoformat(),
        "quote_age_seconds": max(0.0, age_seconds)
    }


def calculate_execution_price(reference_price, side):
    reference_price = finite_positive(reference_price, "preco_referencia")
    if side == "COMPRA":
        return reference_price * (1.0 + DRY_RUN_SLIPPAGE_RATE)
    if side == "VENDA":
        return reference_price * (1.0 - DRY_RUN_SLIPPAGE_RATE)
    raise ValueError("lado_de_execucao_invalido")


def calculate_realized_pnl(exit_notional_usd, exit_fee_usd,
                           cost_basis_usd, entry_fee_usd):
    return (
        float(exit_notional_usd) - float(exit_fee_usd)
        - float(cost_basis_usd) - float(entry_fee_usd)
    )


def serialize_position(position):
    if not position:
        return None
    return {
        "asset": position["asset"],
        "symbol": position["symbol"],
        "quantity": position["quantity"],
        "entry_price": position["entry_price"],
        "cost_basis_usd": position["cost_basis_usd"],
        "entry_fee_usd": position["entry_fee_usd"],
        "stop_loss_price": position.get("stop_loss_price"),
        "take_profit_price": position.get("take_profit_price"),
        "entry_candle_time": position.get("entry_candle_time"),
        "opened_at": position["opened_at"],
        "updated_at": position["updated_at"]
    }


def evaluate_position_protection_ohlc(position, candle):
    """Stop prioritario; gaps e execucao OHLC conservadores."""
    if not position:
        return None
    stop = finite_positive(position.get("stop_loss_price"), "stop_loss_price")
    target = finite_positive(position.get("take_profit_price"), "take_profit_price")
    open_price = finite_positive(candle["open"], "candle_open")
    high = finite_positive(candle["high"], "candle_high")
    low = finite_positive(candle["low"], "candle_low")
    close = finite_positive(candle["close"], "candle_close")
    if high < low or not (low <= open_price <= high and low <= close <= high):
        raise ValueError("ohlc_inconsistente")

    stop_hit = low <= stop
    target_hit = high >= target
    if stop_hit:
        trigger = open_price if open_price <= stop else stop
        return {
            "triggered": True, "reason": "STOP_LOSS",
            "trigger_price": trigger, "stop_loss_price": stop,
            "take_profit_price": target, "candle_time": int(candle["time"]),
            "candle_open": open_price, "candle_high": high,
            "candle_low": low, "both_levels_touched": bool(target_hit),
            "execution_assumption": "stop_priority_conservative_ohlc"
        }
    if target_hit:
        trigger = open_price if open_price >= target else target
        return {
            "triggered": True, "reason": "TAKE_PROFIT",
            "trigger_price": trigger, "stop_loss_price": stop,
            "take_profit_price": target, "candle_time": int(candle["time"]),
            "candle_open": open_price, "candle_high": high,
            "candle_low": low, "both_levels_touched": False,
            "execution_assumption": "target_level_or_favorable_gap_open"
        }
    return {
        "triggered": False, "reason": None, "trigger_price": None,
        "candle_time": int(candle["time"]), "candle_open": open_price,
        "candle_high": high, "candle_low": low
    }


def get_open_position(asset):
    with db_connection() as conn:
        return conn.execute(
            "SELECT * FROM dry_run_positions WHERE asset = %s", (asset,)
        ).fetchone()


def execute_simulated_trade(
    asset, side, strategy, regime_name, signal_time,
    reference_price, price_time, diagnostics, exit_reason=None,
    execution_candle_time=None
):
    """
    Registra fill apenas no livro DRY-RUN.
    Slippage e fee sao calculados uma unica vez, nesta funcao.
    """
    reference_price = finite_positive(reference_price, "preco_referencia")
    execution_price = calculate_execution_price(reference_price, side)
    report = dict(diagnostics or {})
    report["simulation"] = {
        "reference_price_time": price_time,
        "reference_price": reference_price,
        "execution_price": execution_price,
        "slippage_rate": DRY_RUN_SLIPPAGE_RATE,
        "fee_rate_per_side": FEE_RATE,
        "execution_model": "next_candle_open_or_conservative_ohlc",
        "real_exchange_order_sent": False,
        "exit_reason": exit_reason
    }

    with db_connection() as conn:
        conn.execute(
            "SELECT pg_advisory_xact_lock(hashtext(%s))",
            (f"autotrader_dry_run:{asset}",)
        )
        existing = conn.execute("""
            SELECT id FROM dry_run_orders
            WHERE asset = %s AND signal_time = %s AND side = %s
            LIMIT 1
        """, (asset, signal_time, side)).fetchone()
        if existing:
            return {
                "status": "ALREADY_RECORDED",
                "order_id": existing["id"],
                "reason": "sinal_deste_candle_ja_registrado"
            }

        position = conn.execute("""
            SELECT * FROM dry_run_positions
            WHERE asset = %s FOR UPDATE
        """, (asset,)).fetchone()
        if side == "COMPRA" and position:
            return {"status": "POSITION_ALREADY_OPEN",
                    "reason": "ja_existe_posicao_dry_run_aberta",
                    "position": serialize_position(position)}
        if side == "VENDA" and not position:
            return {"status": "NO_OPEN_POSITION",
                    "reason": "venda_bloqueada_sem_posicao_dry_run"}

        if side == "COMPRA":
            requested_usd = DRY_RUN_MAX_ORDER_USD
            quantity = requested_usd / execution_price
            notional_usd = quantity * execution_price
            fee_usd = notional_usd * FEE_RATE
            realized_pnl = None
            stop_loss_price = execution_price * (1.0 - STOP_LOSS_PCT)
            take_profit_price = execution_price * (1.0 + TAKE_PROFIT_PCT)
            report["risk_management"] = {
                "stop_loss_pct": STOP_LOSS_PCT,
                "take_profit_pct": TAKE_PROFIT_PCT,
                "stop_loss_price": stop_loss_price,
                "take_profit_price": take_profit_price
            }
        elif side == "VENDA":
            quantity = finite_positive(position["quantity"], "quantidade_posicao")
            notional_usd = quantity * execution_price
            requested_usd = notional_usd
            fee_usd = notional_usd * FEE_RATE
            realized_pnl = calculate_realized_pnl(
                notional_usd, fee_usd,
                position["cost_basis_usd"], position["entry_fee_usd"]
            )
            stop_loss_price = take_profit_price = None
        else:
            raise ValueError("lado_de_execucao_invalido")

        report_json = json_dump(report)
        row = conn.execute("""
            INSERT INTO dry_run_orders(
                asset, symbol, side, strategy, regime, requested_usd,
                estimated_quantity, reference_price, estimated_fee_usd,
                signal_time, status, report
            )
            VALUES(%s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
                   'SIMULATED_EXECUTED', %s::jsonb)
            ON CONFLICT(asset, signal_time, side) DO NOTHING
            RETURNING id
        """, (
            asset, f"{asset}/USD", side, strategy, regime_name,
            requested_usd, quantity, reference_price, fee_usd,
            signal_time, report_json
        )).fetchone()
        if not row:
            existing = conn.execute("""
                SELECT id FROM dry_run_orders
                WHERE asset = %s AND signal_time = %s AND side = %s
            """, (asset, signal_time, side)).fetchone()
            return {"status": "ALREADY_RECORDED",
                    "order_id": existing["id"] if existing else None}

        order_id = row["id"]
        conn.execute("""
            INSERT INTO dry_run_executions(
                order_id, asset, symbol, side, quantity, execution_price,
                notional_usd, fee_usd, slippage_rate, realized_pnl_usd,
                exit_reason
            )
            VALUES(%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, (
            order_id, asset, f"{asset}/USD", side, quantity,
            execution_price, notional_usd, fee_usd,
            DRY_RUN_SLIPPAGE_RATE, realized_pnl,
            exit_reason if side == "VENDA" else None
        ))

        if side == "COMPRA":
            conn.execute("""
                INSERT INTO dry_run_positions(
                    asset, symbol, quantity, entry_price, cost_basis_usd,
                    entry_fee_usd, entry_order_id, stop_loss_price,
                    take_profit_price, entry_candle_time
                )
                VALUES(%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, (
                asset, f"{asset}/USD", quantity, execution_price,
                notional_usd, fee_usd, order_id, stop_loss_price,
                take_profit_price, execution_candle_time
            ))
        else:
            conn.execute("DELETE FROM dry_run_positions WHERE asset = %s", (asset,))

    return {
        "status": "SIMULATED_EXECUTED",
        "order_id": order_id,
        "side": side,
        "requested_usd": round(requested_usd, 8),
        "executed_quantity": quantity,
        "reference_price": reference_price,
        "execution_price": execution_price,
        "notional_usd": round(notional_usd, 8),
        "estimated_fee_usd": round(fee_usd, 8),
        "realized_pnl_usd": round(realized_pnl, 8) if realized_pnl is not None else None,
        "exit_reason": exit_reason if side == "VENDA" else None,
        "message": "Execucao contabilizada somente no livro DRY-RUN. Nenhuma ordem real foi enviada."
    }


def get_scan_state(asset):
    with db_connection() as conn:
        row = conn.execute(
            "SELECT * FROM dry_run_scan_state WHERE asset = %s", (asset,)
        ).fetchone()
        return row or {
            "asset": asset, "last_signal_time": None,
            "last_protection_time": None
        }


def update_scan_state(asset, signal_time=None, protection_time=None):
    with db_connection() as conn:
        conn.execute("""
            INSERT INTO dry_run_scan_state(
                asset, last_signal_time, last_protection_time, updated_at
            )
            VALUES(%s, %s, %s, NOW())
            ON CONFLICT(asset) DO UPDATE SET
                last_signal_time = COALESCE(
                    EXCLUDED.last_signal_time, dry_run_scan_state.last_signal_time
                ),
                last_protection_time = COALESCE(
                    EXCLUDED.last_protection_time, dry_run_scan_state.last_protection_time
                ),
                updated_at = NOW()
        """, (asset, signal_time, protection_time))


def queue_signal(asset, side, strategy, regime_name, signal_time, diagnostics):
    """
    Persiste sinal e checkpoint no mesmo commit. Assim nao existe candle
    marcado como processado sem a pendencia correspondente ter sido salva.
    """
    with db_connection() as conn:
        conn.execute(
            "SELECT pg_advisory_xact_lock(hashtext(%s))",
            (f"autotrader_dry_run:{asset}",)
        )
        row = conn.execute("""
            INSERT INTO dry_run_pending_signals(
                asset, side, strategy, regime, signal_time, diagnostics, status
            )
            VALUES(%s, %s, %s, %s, %s, %s::jsonb, 'PENDING')
            ON CONFLICT(asset, signal_time, side) DO NOTHING
            RETURNING id
        """, (
            asset, side, strategy, regime_name,
            signal_time, json_dump(diagnostics or {})
        )).fetchone()
        conn.execute("""
            INSERT INTO dry_run_scan_state(asset, last_signal_time, updated_at)
            VALUES(%s, %s, NOW())
            ON CONFLICT(asset) DO UPDATE SET
                last_signal_time = GREATEST(
                    COALESCE(dry_run_scan_state.last_signal_time, 0),
                    EXCLUDED.last_signal_time
                ),
                updated_at = NOW()
        """, (asset, signal_time))
        return row is not None


def process_pending_signal(asset, available_candles):
    """Executa cada pendencia na abertura do primeiro candle posterior ao sinal."""
    with db_connection() as conn:
        pending = conn.execute("""
            SELECT * FROM dry_run_pending_signals
            WHERE asset = %s AND status = 'PENDING'
            ORDER BY signal_time ASC
            LIMIT 1
        """, (asset,)).fetchone()
    if not pending:
        return None

    next_candle = next((
        candle for candle in available_candles
        if int(candle["time"]) > int(pending["signal_time"])
    ), None)
    if next_candle is None:
        return {
            "status": "WAITING_NEXT_CANDLE",
            "signal_time": pending["signal_time"]
        }

    next_time = int(next_candle["time"])
    diagnostics = pending["diagnostics"] or {}
    result = execute_simulated_trade(
        asset=asset,
        side=pending["side"],
        strategy=pending["strategy"],
        regime_name=pending["regime"],
        signal_time=int(pending["signal_time"]),
        reference_price=float(next_candle["open"]),
        price_time=datetime.fromtimestamp(next_time, tz=timezone.utc).isoformat(),
        diagnostics={
            **(diagnostics if isinstance(diagnostics, dict) else {}),
            "entry_timing": {
                "signal_candle_time": int(pending["signal_time"]),
                "execution_candle_time": next_time,
                "execution_reference": "next_candle_open",
                "is_historical_simulated_fill": True
            }
        },
        exit_reason="ADAPTIVE_SELL_SIGNAL" if pending["side"] == "VENDA" else None,
        execution_candle_time=next_time
    )

    # Se o processo caiu depois do fill e antes deste UPDATE, a repeticao
    # encontra a ordem existente e a reconhece como executada (idempotencia).
    order_id = result.get("order_id")
    completed = result.get("status") in ("SIMULATED_EXECUTED", "ALREADY_RECORDED")
    with db_connection() as conn:
        conn.execute("""
            UPDATE dry_run_pending_signals
            SET status = %s, execution_order_id = %s,
                next_candle_time = %s, updated_at = NOW()
            WHERE id = %s AND status = 'PENDING'
        """, (
            "EXECUTED" if completed else "REJECTED",
            order_id, next_time, pending["id"]
        ))
    if result.get("status") == "ALREADY_RECORDED":
        result["status"] = "SIMULATED_EXECUTED_ALREADY_RECORDED"
        result["message"] = (
            "A ordem DRY-RUN ja existia; a pendencia foi reconciliada sem duplicar execucao."
        )
    return result


def process_ohlc_protection(asset, closed_candles):
    """
    Processa TODOS os candles fechados ainda nao avaliados desde a entrada.
    O checkpoint so avanca depois de uma avaliacao sem toque ou de uma
    saida confirmada/reconciliada.
    """
    position = get_open_position(asset)
    if not position:
        return None

    state = get_scan_state(asset)
    last_protection = state.get("last_protection_time")
    entry_candle_time = position.get("entry_candle_time")

    if entry_candle_time is None:
        # Posicoes antigas: nao presumir que o candle de abertura foi conhecido.
        opened_at = position.get("opened_at")
        entry_candle_time = (
            int(opened_at.timestamp()) if hasattr(opened_at, "timestamp") else 0
        )

    eligible = [
        candle for candle in closed_candles
        if int(candle["time"]) >= int(entry_candle_time)
        and (last_protection is None or int(candle["time"]) > int(last_protection))
    ]

    outcomes = []
    for candle in eligible:
        # Reconfere a posicao em cada iteracao; uma saida encerra o ciclo.
        position = get_open_position(asset)
        if not position:
            break

        protection = evaluate_position_protection_ohlc(position, candle)
        candle_time = int(candle["time"])

        if not protection["triggered"]:
            update_scan_state(asset, protection_time=candle_time)
            outcomes.append({
                "status": "PROTECTION_NOT_TRIGGERED",
                "candle_time": candle_time
            })
            continue

        diagnostics = {
            "risk_management": {
                **protection,
                "stop_loss_pct": STOP_LOSS_PCT,
                "take_profit_pct": TAKE_PROFIT_PCT,
                "slippage_rate": DRY_RUN_SLIPPAGE_RATE,
                "fee_rate_per_side": FEE_RATE
            }
        }
        result = execute_simulated_trade(
            asset=asset,
            side="VENDA",
            strategy="risk_management",
            regime_name="protection_exit",
            signal_time=candle_time,
            reference_price=protection["trigger_price"],
            price_time=datetime.fromtimestamp(
                candle_time, tz=timezone.utc
            ).isoformat(),
            diagnostics=diagnostics,
            exit_reason=protection["reason"],
            execution_candle_time=candle_time
        )

        # Avanca somente se a venda foi gravada ou se a mesma ordem ja existe.
        if result.get("status") in ("SIMULATED_EXECUTED", "ALREADY_RECORDED"):
            update_scan_state(asset, protection_time=candle_time)
            if result.get("status") == "ALREADY_RECORDED":
                result["status"] = "SIMULATED_EXECUTED_ALREADY_RECORDED"
            outcomes.append(result)
            break

        # Falha/rejeicao: nao avanca o checkpoint; o candle sera tentado novamente.
        outcomes.append(result)
        break

    if not outcomes:
        return {"status": "NO_NEW_PROTECTION_CANDLES"}
    return {
        "status": outcomes[-1].get("status", "PROTECTION_CHECKED"),
        "processed_candles": len(outcomes),
        "details": outcomes
    }


@router.get("/api/dry-run/status")
def dry_run_status(
    x_app_token: Optional[str] = Header(default=None, alias="X-App-Token")
):
    require_token(x_app_token)
    with db_connection() as conn:
        count = conn.execute(
            "SELECT COUNT(*) AS total FROM dry_run_orders"
        ).fetchone()["total"]
        executed_count = conn.execute(
            "SELECT COUNT(*) AS total FROM dry_run_executions"
        ).fetchone()["total"]
        pnl_row = conn.execute("""
            SELECT COALESCE(SUM(realized_pnl_usd), 0) AS realized_pnl
            FROM dry_run_executions WHERE side = 'VENDA'
        """).fetchone()
        positions = conn.execute("""
            SELECT asset, symbol, quantity, entry_price, cost_basis_usd,
                   entry_fee_usd, stop_loss_price, take_profit_price,
                   entry_candle_time, opened_at, updated_at
            FROM dry_run_positions ORDER BY asset
        """).fetchall()
        recent = conn.execute("""
            SELECT id, asset, symbol, side, strategy, regime, requested_usd,
                   estimated_quantity, reference_price, estimated_fee_usd,
                   signal_time, status, created_at
            FROM dry_run_orders ORDER BY id DESC LIMIT 10
        """).fetchall()
        pending_count = conn.execute("""
            SELECT COUNT(*) AS total FROM dry_run_pending_signals
            WHERE status = 'PENDING'
        """).fetchone()["total"]

    return {
        "app_version": APP_VERSION, "mode": "DRY_RUN", "status": "ACTIVE",
        "orders_enabled": False, "private_api_used": False,
        "real_trading_enabled": False, "max_order_usd": DRY_RUN_MAX_ORDER_USD,
        "fee_rate_per_side": FEE_RATE,
        "slippage_rate_per_side": DRY_RUN_SLIPPAGE_RATE,
        "stop_loss_pct": STOP_LOSS_PCT, "take_profit_pct": TAKE_PROFIT_PCT,
        "total_records": count, "total_simulated_executions": executed_count,
        "pending_signals": pending_count,
        "realized_pnl_usd": float(pnl_row["realized_pnl"] or 0),
        "open_positions": positions, "recent_orders": recent, "time": now_iso(),
        "note": (
            "Entradas adaptativas usam a abertura do candle seguinte. "
            "Stop/alvo percorrem candles OHLC fechados ainda nao processados, "
            "com stop prioritario. Precos sao referencias simuladas, nao fills reais."
        )
    }


@router.post("/api/dry-run/scan")
def dry_run_scan(
    x_app_token: Optional[str] = Header(default=None, alias="X-App-Token")
):
    require_token(x_app_token)
    results = []
    created = 0
    config = EngineConfig(fee_rate=FEE_RATE)

    for asset in ASSETS:
        try:
            closed_candles, current_candle = fetch_candle_data(asset)
            if len(closed_candles) < MIN_CANDLES:
                results.append({
                    "asset": asset, "status": "SKIPPED",
                    "reason": "candles_insuficientes",
                    "candles_received": len(closed_candles),
                    "minimum_required": MIN_CANDLES
                })
                continue

            latest_closed = closed_candles[-1]
            signal_time = int(latest_closed["time"])

            # Primeiro recupera/resolve pendencias persistidas.
            pending_result = process_pending_signal(
                asset, closed_candles + [current_candle]
            )
            if pending_result and pending_result.get("status", "").startswith("SIMULATED_EXECUTED"):
                created += 1

            # Percorre candles de protecao atrasados, nao apenas o ultimo.
            protection_result = process_ohlc_protection(asset, closed_candles)
            if protection_result and protection_result.get("status", "").startswith("SIMULATED_EXECUTED"):
                created += 1
                results.append({
                    "asset": asset, "decision": "VENDA",
                    "status": protection_result["status"],
                    "protection": protection_result,
                    "pending_execution": pending_result
                })
                continue

            with db_connection() as conn:
                pending_exists = conn.execute("""
                    SELECT 1 FROM dry_run_pending_signals
                    WHERE asset = %s AND status = 'PENDING' LIMIT 1
                """, (asset,)).fetchone()

            if pending_exists:
                results.append({
                    "asset": asset, "status": "PENDING_NEXT_OPEN",
                    "pending_execution": pending_result,
                    "signal_candle_time": signal_time
                })
                continue

            state = get_scan_state(asset)
            last_signal_time = state.get("last_signal_time")
            if last_signal_time is not None and signal_time <= int(last_signal_time):
                results.append({
                    "asset": asset, "status": "CANDLE_ALREADY_PROCESSED",
                    "signal_candle_time": signal_time,
                    "last_processed_signal_time": int(last_signal_time),
                    "pending_execution": pending_result
                })
                continue

            decision = adaptive_decision(closed_candles, config)
            if not isinstance(decision, dict):
                raise ValueError("resposta_motor_adaptativo_invalida")

            diagnostics = diagnostic_summary(decision)
            side = str(decision.get("decision", "NEUTRO")).upper()

            if not decision.get("approved"):
                update_scan_state(asset, signal_time=signal_time)
                results.append({
                    "asset": asset, "status": "NOT_APPROVED",
                    "decision": side,
                    "reason": decision.get("reason", "estrategia_nao_aprovada"),
                    "diagnostics": diagnostics
                })
                continue

            if side not in ("COMPRA", "VENDA"):
                update_scan_state(asset, signal_time=signal_time)
                results.append({
                    "asset": asset, "status": "NO_SIGNAL",
                    "decision": side or "NEUTRO",
                    "reason": decision.get("reason", "sem_sinal_atual"),
                    "diagnostics": diagnostics
                })
                continue

            position = get_open_position(asset)
            if side == "COMPRA" and position:
                update_scan_state(asset, signal_time=signal_time)
                results.append({
                    "asset": asset, "status": "POSITION_ALREADY_OPEN",
                    "decision": side
                })
                continue
            if side == "VENDA" and not position:
                update_scan_state(asset, signal_time=signal_time)
                results.append({
                    "asset": asset, "status": "NO_OPEN_POSITION",
                    "decision": side,
                    "reason": "venda_bloqueada_sem_posicao_dry_run"
                })
                continue

            regime_data = decision.get("regime")
            regime_name = (
                regime_data.get("regime")
                if isinstance(regime_data, dict)
                else str(regime_data or "")
            )
            queued = queue_signal(
                asset=asset, side=side, strategy=decision.get("strategy"),
                regime_name=regime_name, signal_time=signal_time,
                diagnostics=diagnostics
            )
            results.append({
                "asset": asset,
                "status": "SIGNAL_QUEUED" if queued else "SIGNAL_ALREADY_QUEUED",
                "decision": side, "signal_time": signal_time,
                "execution_rule": "next_candle_open",
                "diagnostics": diagnostics
            })

        except Exception as exc:
            logger.exception("Falha DRY-RUN para %s", asset)
            results.append({
                "asset": asset, "status": "ERROR", "reason": str(exc)
            })

    return {
        "app_version": APP_VERSION, "mode": "DRY_RUN",
        "status": "SCAN_COMPLETE", "orders_enabled": False,
        "private_api_used": False, "real_trading_enabled": False,
        "new_simulated_executions": created, "results": results,
        "time": now_iso(),
        "warning": (
            "Todas as execucoes sao contabilizacoes internas. Nenhuma ordem "
            "real foi enviada a Kraken. A abertura seguinte e usada como fill "
            "historico simulado; isso nao representa execucao em tempo real garantida."
        )
    }


@router.get("/api/dry-run/history")
def dry_run_history(
    limit: int = 50,
    x_app_token: Optional[str] = Header(default=None, alias="X-App-Token")
):
    require_token(x_app_token)
    limit = max(1, min(int(limit), 100))
    with db_connection() as conn:
        rows = conn.execute("""
            SELECT o.id, o.asset, o.symbol, o.side, o.strategy, o.regime,
                   o.requested_usd, o.estimated_quantity, o.reference_price,
                   o.estimated_fee_usd, o.signal_time, o.status, o.created_at,
                   o.report, e.quantity AS executed_quantity,
                   e.execution_price, e.notional_usd AS executed_notional_usd,
                   e.fee_usd AS executed_fee_usd, e.slippage_rate,
                   e.realized_pnl_usd, e.exit_reason, e.executed_at
            FROM dry_run_orders o
            LEFT JOIN dry_run_executions e ON e.order_id = o.id
            ORDER BY o.id DESC LIMIT %s
        """, (limit,)).fetchall()
        positions = conn.execute("""
            SELECT asset, symbol, quantity, entry_price, cost_basis_usd,
                   entry_fee_usd, stop_loss_price, take_profit_price,
                   entry_candle_time, opened_at, updated_at
            FROM dry_run_positions ORDER BY asset
        """).fetchall()
        pending = conn.execute("""
            SELECT id, asset, side, strategy, regime, signal_time, status,
                   next_candle_time, created_at, updated_at
            FROM dry_run_pending_signals
            WHERE status = 'PENDING' ORDER BY created_at ASC
        """).fetchall()

    return {
        "app_version": APP_VERSION, "mode": "DRY_RUN",
        "orders_enabled": False, "private_api_used": False,
        "count": len(rows), "orders": rows, "open_positions": positions,
        "pending_signals": pending, "time": now_iso(),
        "note": (
            "SIMULATED_INTENT e historico de intencao; SIMULATED_EXECUTED "
            "e execucao contabilizada no livro DRY-RUN. Nenhuma ordem real e enviada."
        )
    }
