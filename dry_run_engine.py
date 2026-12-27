"""
AutoTrader IA 5.9.0 — DRY-RUN isolado.

- Consulta somente dados publicos da Kraken.
- Nao utiliza credenciais privadas.
- Nao envia, altera ou cancela ordens.
- Mantem ordens, posicoes e execucoes em tabelas DRY-RUN separadas.
- Venda simulada somente quando existe posicao aberta.
- Distingue sinal, execucao simulada e PnL realizado.
- Implementa stop-loss de 2% e take-profit de 4% no DRY-RUN.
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

FEE_RATE = max(
    0.0,
    float(os.getenv("FEE_PERCENT", "0.0026"))
)

DRY_RUN_SLIPPAGE_RATE = min(
    0.01,
    max(
        0.0,
        float(os.getenv("DRY_RUN_SLIPPAGE_RATE", "0.0005"))
    )
)

DRY_RUN_MAX_ORDER_USD = min(
    2.0,
    max(
        0.25,
        float(os.getenv("DRY_RUN_MAX_ORDER_USD", "2.0"))
    )
)

# Protecao da posicao simulada.
STOP_LOSS_PCT = 0.02
TAKE_PROFIT_PCT = 0.04

# Cotacoes com mais de 120 segundos nao sao aceitas.
MAX_QUOTE_AGE_SECONDS = 120
MAX_FUTURE_QUOTE_SECONDS = 30

ASSETS = ("BTC", "ETH", "ADA", "SOL")


# Cliente exclusivamente publico.
# Nao configurar API key ou secret.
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
    """
    Valida APP_TOKEN sem registrar o token em logs ou respostas.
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
    """
    Remove valores nao finitos para compatibilidade com JSON e JSONB.
    """

    if isinstance(value, float):
        return value if math.isfinite(value) else None

    if isinstance(value, dict):
        return {
            str(key): safe_json(item)
            for key, item in value.items()
        }

    if isinstance(value, (list, tuple)):
        return [
            safe_json(item)
            for item in value
        ]

    return value


def diagnostic_summary(decision):
    """
    Extrai diagnosticos do motor adaptativo sem alterar
    criterios de aprovacao ou sinais.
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
    database_url = os.getenv(
        "DATABASE_URL",
        ""
    ).strip()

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
    """
    Migracoes aditivas.

    Cria as tabelas DRY-RUN caso ainda nao existam.

    Adiciona os campos de stop-loss, take-profit e motivo
    de saida sem apagar o historico existente.
    """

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

        # Migracoes aditivas para posicoes ja existentes.
        conn.execute("""
            ALTER TABLE dry_run_positions
            ADD COLUMN IF NOT EXISTS stop_loss_price DOUBLE PRECISION
        """)

        conn.execute("""
            ALTER TABLE dry_run_positions
            ADD COLUMN IF NOT EXISTS take_profit_price DOUBLE PRECISION
        """)

        # Motivo da saida fica no registro da execucao.
        conn.execute("""
            ALTER TABLE dry_run_executions
            ADD COLUMN IF NOT EXISTS exit_reason TEXT
        """)

        # Preenche os niveis de protecao de posicoes antigas
        # que ainda estejam abertas.
        conn.execute("""
            UPDATE dry_run_positions
            SET
                stop_loss_price = entry_price * (1.0 - %s),
                take_profit_price = entry_price * (1.0 + %s),
                updated_at = NOW()
            WHERE
                stop_loss_price IS NULL
                OR take_profit_price IS NULL
        """, (
            STOP_LOSS_PCT,
            TAKE_PROFIT_PCT
        ))

        conn.execute("""
            CREATE INDEX IF NOT EXISTS idx_dry_run_executions_asset_time
            ON dry_run_executions(asset, executed_at DESC)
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
    """
    Consulta cotacao publica atual.

    COMPRA utiliza ask.
    VENDA utiliza bid.

    Nao usa fallback para last, pois isso poderia produzir
    uma execucao com preco inadequado para o lado da operacao.

    Bloqueia cotacoes sem timestamp ou fora da janela
    de atualidade definida.
    """

    ticker = public_exchange.fetch_ticker(
        f"{asset}/USD"
    )

    if side == "COMPRA":
        candidate = ticker.get("ask")
    elif side == "VENDA":
        candidate = ticker.get("bid")
    else:
        raise ValueError("lado_de_cotacao_invalido")

    price = finite_positive(
        candidate,
        "preco_publico"
    )

    ticker_timestamp = ticker.get("timestamp")

    if ticker_timestamp is None:
        raise ValueError(
            "cotacao_sem_timestamp_execucao_bloqueada"
        )

    timestamp_ms = finite_positive(
        ticker_timestamp,
        "timestamp_cotacao"
    )

    quote_datetime = datetime.fromtimestamp(
        timestamp_ms / 1000,
        tz=timezone.utc
    )

    now = datetime.now(timezone.utc)

    age_seconds = (
        now - quote_datetime
    ).total_seconds()

    if age_seconds > MAX_QUOTE_AGE_SECONDS:
        raise ValueError(
            "cotacao_publica_desatualizada"
        )

    if age_seconds < -MAX_FUTURE_QUOTE_SECONDS:
        raise ValueError(
            "timestamp_cotacao_invalido_no_futuro"
        )

    return {
        "price": price,
        "price_time": quote_datetime.isoformat(),
        "quote_age_seconds": max(0.0, age_seconds)
    }


def calculate_execution_price(reference_price, side):
    """
    Aplica slippage adverso explicito ao preco de referencia.
    """

    reference_price = finite_positive(
        reference_price,
        "preco_referencia"
    )

    if side == "COMPRA":
        return reference_price * (
            1.0 + DRY_RUN_SLIPPAGE_RATE
        )

    if side == "VENDA":
        return reference_price * (
            1.0 - DRY_RUN_SLIPPAGE_RATE
        )

    raise ValueError(
        "lado_de_execucao_invalido"
    )


def calculate_realized_pnl(
    exit_notional_usd,
    exit_fee_usd,
    cost_basis_usd,
    entry_fee_usd
):
    """
    PnL liquido estimado.

    Desconta:
    - custo da compra;
    - taxa da compra;
    - taxa da venda.
    """

    return (
        float(exit_notional_usd)
        - float(exit_fee_usd)
        - float(cost_basis_usd)
        - float(entry_fee_usd)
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
        "opened_at": position["opened_at"],
        "updated_at": position["updated_at"]
    }


def get_open_position(asset):
    """
    Leitura simples da posicao aberta.

    A execucao efetiva continua protegida por advisory lock
    e FOR UPDATE dentro de execute_simulated_trade().
    """

    with db_connection() as conn:

        return conn.execute("""
            SELECT *
            FROM dry_run_positions
            WHERE asset = %s
        """, (
            asset,
        )).fetchone()


def evaluate_position_protection(position, current_bid):
    """
    Verifica stop-loss e take-profit usando a cotacao bid.

    O stop tem prioridade caso uma posicao esteja com niveis
    inconsistentes ou ambos os limites sejam ultrapassados.

    Esta verificacao usa cotacao pontual, nao OHLC intrabar.
    """

    if not position:
        return None

    bid = finite_positive(
        current_bid,
        "cotacao_bid"
    )

    stop_price = position.get("stop_loss_price")
    target_price = position.get("take_profit_price")

    if stop_price is None or target_price is None:
        raise ValueError(
            "posicao_sem_niveis_de_protecao"
        )

    stop_price = finite_positive(
        stop_price,
        "stop_loss_price"
    )

    target_price = finite_positive(
        target_price,
        "take_profit_price"
    )

    # Prioridade conservadora do stop.
    if bid <= stop_price:
        return {
            "triggered": True,
            "reason": "STOP_LOSS",
            "trigger_price": stop_price,
            "observed_bid": bid
        }

    if bid >= target_price:
        return {
            "triggered": True,
            "reason": "TAKE_PROFIT",
            "trigger_price": target_price,
            "observed_bid": bid
        }

    return {
        "triggered": False,
        "reason": None,
        "trigger_price": None,
        "observed_bid": bid
    }


def execute_simulated_trade(
    asset,
    side,
    strategy,
    regime_name,
    signal_time,
    reference_price,
    price_time,
    diagnostics,
    exit_reason=None
):
    """
    Executa contabilmente apenas no livro DRY-RUN.

    COMPRA:
    - abre uma posicao simulada;
    - registra quantidade, preco e taxa;
    - grava stop-loss e take-profit.

    VENDA:
    - exige posicao aberta;
    - fecha integralmente a posicao;
    - calcula PnL liquido estimado;
    - registra o motivo da saida.

    Nenhuma ordem e enviada a exchange.
    """

    execution_price = calculate_execution_price(
        reference_price,
        side
    )

    report = dict(diagnostics or {})

    report["simulation"] = {
        "reference_price_time": price_time,
        "reference_price": reference_price,
        "execution_price": execution_price,
        "slippage_rate": DRY_RUN_SLIPPAGE_RATE,
        "fee_rate_per_side": FEE_RATE,
        "execution_model": "simulated_immediate_fill",
        "real_exchange_order_sent": False,
        "exit_reason": exit_reason
    }

    report_json = json.dumps(
        safe_json(report),
        ensure_ascii=False,
        allow_nan=False,
        default=str
    )

    with db_connection() as conn:

        # Bloqueio transacional por ativo.
        conn.execute(
            "SELECT pg_advisory_xact_lock(hashtext(%s))",
            (f"autotrader_dry_run:{asset}",)
        )

        existing_order = conn.execute("""
            SELECT id
            FROM dry_run_orders
            WHERE asset = %s
              AND signal_time = %s
              AND side = %s
            LIMIT 1
        """, (
            asset,
            signal_time,
            side
        )).fetchone()

        if existing_order:
            return {
                "status": "ALREADY_RECORDED",
                "reason": "sinal_deste_candle_ja_registrado"
            }

        position = conn.execute("""
            SELECT *
            FROM dry_run_positions
            WHERE asset = %s
            FOR UPDATE
        """, (
            asset,
        )).fetchone()

        if side == "COMPRA" and position:

            return {
                "status": "POSITION_ALREADY_OPEN",
                "reason": "ja_existe_posicao_dry_run_aberta",
                "position": serialize_position(position)
            }

        if side == "VENDA" and not position:

            return {
                "status": "NO_OPEN_POSITION",
                "reason": "venda_bloqueada_sem_posicao_dry_run"
            }

        if side == "COMPRA":

            requested_usd = DRY_RUN_MAX_ORDER_USD

            quantity = (
                requested_usd / execution_price
            )

            notional_usd = (
                quantity * execution_price
            )

            fee_usd = (
                notional_usd * FEE_RATE
            )

            realized_pnl = None

            stop_loss_price = (
                execution_price * (1.0 - STOP_LOSS_PCT)
            )

            take_profit_price = (
                execution_price * (1.0 + TAKE_PROFIT_PCT)
            )

            report["risk_management"] = {
                "stop_loss_pct": STOP_LOSS_PCT,
                "take_profit_pct": TAKE_PROFIT_PCT,
                "stop_loss_price": stop_loss_price,
                "take_profit_price": take_profit_price
            }

            report_json = json.dumps(
                safe_json(report),
                ensure_ascii=False,
                allow_nan=False,
                default=str
            )

        else:

            quantity = finite_positive(
                position["quantity"],
                "quantidade_posicao"
            )

            notional_usd = (
                quantity * execution_price
            )

            requested_usd = notional_usd

            fee_usd = (
                notional_usd * FEE_RATE
            )

            realized_pnl = calculate_realized_pnl(
                notional_usd,
                fee_usd,
                position["cost_basis_usd"],
                position["entry_fee_usd"]
            )

            stop_loss_price = None
            take_profit_price = None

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
                'SIMULATED_EXECUTED',
                %s::jsonb
            )
            ON CONFLICT(asset, signal_time, side)
            DO NOTHING
            RETURNING id
        """, (
            asset,
            f"{asset}/USD",
            side,
            strategy,
            regime_name,
            requested_usd,
            quantity,
            reference_price,
            fee_usd,
            signal_time,
            report_json
        )).fetchone()

        if not row:

            return {
                "status": "ALREADY_RECORDED",
                "reason": "sinal_deste_candle_ja_registrado"
            }

        order_id = row["id"]

        conn.execute("""
            INSERT INTO dry_run_executions(
                order_id,
                asset,
                symbol,
                side,
                quantity,
                execution_price,
                notional_usd,
                fee_usd,
                slippage_rate,
                realized_pnl_usd,
                exit_reason
            )
            VALUES(
                %s, %s, %s, %s, %s,
                %s, %s, %s, %s, %s, %s
            )
        """, (
            order_id,
            asset,
            f"{asset}/USD",
            side,
            quantity,
            execution_price,
            notional_usd,
            fee_usd,
            DRY_RUN_SLIPPAGE_RATE,
            realized_pnl,
            exit_reason if side == "VENDA" else None
        ))

        if side == "COMPRA":

            conn.execute("""
                INSERT INTO dry_run_positions(
                    asset,
                    symbol,
                    quantity,
                    entry_price,
                    cost_basis_usd,
                    entry_fee_usd,
                    entry_order_id,
                    stop_loss_price,
                    take_profit_price
                )
                VALUES(
                    %s, %s, %s, %s, %s,
                    %s, %s, %s, %s
                )
            """, (
                asset,
                f"{asset}/USD",
                quantity,
                execution_price,
                notional_usd,
                fee_usd,
                order_id,
                stop_loss_price,
                take_profit_price
            ))

        else:

            conn.execute("""
                DELETE FROM dry_run_positions
                WHERE asset = %s
            """, (
                asset,
            ))

    return {
        "status": "SIMULATED_EXECUTED",
        "order_id": order_id,
        "side": side,
        "requested_usd": round(
            requested_usd,
            8
        ),
        "executed_quantity": quantity,
        "reference_price": reference_price,
        "execution_price": execution_price,
        "notional_usd": round(
            notional_usd,
            8
        ),
        "estimated_fee_usd": round(
            fee_usd,
            8
        ),
        "realized_pnl_usd": (
            round(realized_pnl, 8)
            if realized_pnl is not None
            else None
        ),
        "exit_reason": (
            exit_reason if side == "VENDA" else None
        ),
        "message": (
            "Execucao contabilizada somente no livro DRY-RUN. "
            "Nenhuma ordem real foi enviada."
        )
    }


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

        executed_count = conn.execute("""
            SELECT COUNT(*) AS total
            FROM dry_run_executions
        """).fetchone()["total"]

        pnl_row = conn.execute("""
            SELECT COALESCE(
                SUM(realized_pnl_usd),
                0
            ) AS realized_pnl
            FROM dry_run_executions
            WHERE side = 'VENDA'
        """).fetchone()

        positions = conn.execute("""
            SELECT
                asset,
                symbol,
                quantity,
                entry_price,
                cost_basis_usd,
                entry_fee_usd,
                stop_loss_price,
                take_profit_price,
                opened_at,
                updated_at
            FROM dry_run_positions
            ORDER BY asset
        """).fetchall()

        recent = conn.execute("""
            SELECT
                id,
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
                created_at
            FROM dry_run_orders
            ORDER BY id DESC
            LIMIT 10
        """).fetchall()

    return {
        "app_version": APP_VERSION,
        "mode": "DRY_RUN",
        "status": "ACTIVE",
        "orders_enabled": False,
        "private_api_used": False,
        "real_trading_enabled": False,
        "max_order_usd": DRY_RUN_MAX_ORDER_USD,
        "fee_rate_per_side": FEE_RATE,
        "slippage_rate_per_side": DRY_RUN_SLIPPAGE_RATE,
        "stop_loss_pct": STOP_LOSS_PCT,
        "take_profit_pct": TAKE_PROFIT_PCT,
        "total_records": count,
        "total_simulated_executions": executed_count,
        "realized_pnl_usd": float(
            pnl_row["realized_pnl"] or 0
        ),
        "open_positions": positions,
        "recent_orders": recent,
        "time": now_iso(),
        "note": (
            "PnL realizado considera somente posicoes fechadas "
            "pelo livro DRY-RUN. Stop-loss e take-profit sao "
            "verificados durante as varreduras. Intencoes antigas "
            "nao sao convertidas retroativamente em execucoes."
        )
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

            signal_time = int(
                candles[-1]["time"]
            )

            # -------------------------------------------------
            # 1. Verifica primeiro se existe posicao aberta.
            # -------------------------------------------------

            position = get_open_position(asset)

            protection = None
            quote = None

            if position:

                # Para fechar uma posicao, utiliza o BID.
                quote = fetch_reference_price(
                    asset,
                    "VENDA"
                )

                protection = evaluate_position_protection(
                    position,
                    quote["price"]
                )

                # Stop e alvo possuem prioridade sobre o sinal.
                if protection and protection["triggered"]:

                    protection_diagnostics = {
                        "risk_management": {
                            "trigger": protection["reason"],
                            "trigger_price": protection["trigger_price"],
                            "observed_bid": protection["observed_bid"],
                            "stop_loss_price": position["stop_loss_price"],
                            "take_profit_price": position["take_profit_price"],
                            "stop_loss_pct": STOP_LOSS_PCT,
                            "take_profit_pct": TAKE_PROFIT_PCT,
                            "quote_age_seconds": quote["quote_age_seconds"]
                        }
                    }

                    execution = execute_simulated_trade(
                        asset=asset,
                        side="VENDA",
                        strategy="risk_management",
                        regime_name="protection_exit",
                        signal_time=signal_time,
                        reference_price=quote["price"],
                        price_time=quote["price_time"],
                        diagnostics=protection_diagnostics,
                        exit_reason=protection["reason"]
                    )

                    if execution["status"] == "SIMULATED_EXECUTED":
                        created += 1

                    results.append({
                        "asset": asset,
                        "decision": "VENDA",
                        "status": execution["status"],
                        "protection_triggered": protection["reason"],
                        **execution
                    })

                    continue

            # -------------------------------------------------
            # 2. Avalia o motor adaptativo 5.9.0.
            # -------------------------------------------------

            decision = adaptive_decision(
                candles,
                config
            )

            if not isinstance(decision, dict):
                raise ValueError(
                    "resposta_motor_adaptativo_invalida"
                )

            diagnostics = diagnostic_summary(
                decision
            )

            side = str(
                decision.get(
                    "decision",
                    "NEUTRO"
                )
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
                    "position_protection_checked": bool(position),
                    "diagnostics": diagnostics
                })

                continue

            # Aprovacao do backtest nao significa sinal atual.
            if side not in ("COMPRA", "VENDA"):

                results.append({
                    "asset": asset,
                    "status": "NO_SIGNAL",
                    "decision": side or "NEUTRO",
                    "reason": decision.get(
                        "reason",
                        "sem_sinal_atual"
                    ),
                    "position_protection_checked": bool(position),
                    "protection_triggered": False,
                    "diagnostics": diagnostics
                })

                continue

            # -------------------------------------------------
            # 3. Obtem cotacao adequada ao lado da operacao.
            # -------------------------------------------------

            if side == "VENDA" and position and quote:
                # Reutiliza o BID ja consultado para protecao.
                execution_quote = quote
            else:
                execution_quote = fetch_reference_price(
                    asset,
                    side
                )

            regime_data = decision.get("regime")

            if isinstance(regime_data, dict):
                regime_name = regime_data.get("regime")
            else:
                regime_name = str(
                    regime_data or ""
                )

            execution = execute_simulated_trade(
                asset=asset,
                side=side,
                strategy=decision.get("strategy"),
                regime_name=regime_name,
                signal_time=signal_time,
                reference_price=execution_quote["price"],
                price_time=execution_quote["price_time"],
                diagnostics={
                    **diagnostics,
                    "quote_age_seconds": execution_quote["quote_age_seconds"]
                },
                exit_reason=(
                    "ADAPTIVE_SELL_SIGNAL"
                    if side == "VENDA"
                    else None
                )
            )

            if execution["status"] == "SIMULATED_EXECUTED":
                created += 1

            results.append({
                "asset": asset,
                "decision": side,
                "position_protection_checked": bool(position),
                **execution,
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
        "app_version": APP_VERSION,
        "mode": "DRY_RUN",
        "status": "SCAN_COMPLETE",
        "orders_enabled": False,
        "private_api_used": False,
        "real_trading_enabled": False,
        "new_simulated_executions": created,
        "results": results,
        "time": now_iso(),
        "warning": (
            "Execucoes sao contabilizacoes internas simuladas; "
            "nenhuma ordem real foi enviada a Kraken. "
            "Stop-loss e take-profit dependem da cotacao publica "
            "observada durante cada varredura."
        )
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

    limit = max(
        1,
        min(int(limit), 100)
    )

    with db_connection() as conn:

        rows = conn.execute("""
            SELECT
                o.id,
                o.asset,
                o.symbol,
                o.side,
                o.strategy,
                o.regime,
                o.requested_usd,
                o.estimated_quantity,
                o.reference_price,
                o.estimated_fee_usd,
                o.signal_time,
                o.status,
                o.created_at,
                o.report,
                e.quantity AS executed_quantity,
                e.execution_price,
                e.notional_usd AS executed_notional_usd,
                e.fee_usd AS executed_fee_usd,
                e.slippage_rate,
                e.realized_pnl_usd,
                e.exit_reason,
                e.executed_at
            FROM dry_run_orders o
            LEFT JOIN dry_run_executions e
                ON e.order_id = o.id
            ORDER BY o.id DESC
            LIMIT %s
        """, (
            limit,
        )).fetchall()

        positions = conn.execute("""
            SELECT
                asset,
                symbol,
                quantity,
                entry_price,
                cost_basis_usd,
                entry_fee_usd,
                stop_loss_price,
                take_profit_price,
                opened_at,
                updated_at
            FROM dry_run_positions
            ORDER BY asset
        """).fetchall()

    return {
        "app_version": APP_VERSION,
        "mode": "DRY_RUN",
        "orders_enabled": False,
        "private_api_used": False,
        "count": len(rows),
        "orders": rows,
        "open_positions": positions,
        "time": now_iso(),
        "note": (
            "SIMULATED_INTENT representa somente registro historico "
            "de intencao. SIMULATED_EXECUTED representa execucao "
            "contabilizada no livro DRY-RUN, nunca uma ordem real. "
            "exit_reason identifica saidas por stop, alvo ou sinal."
        )
    }
