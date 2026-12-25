
import os
import json
import math
import asyncio
import logging
import urllib.request
from datetime import datetime, timezone, timedelta
from contextlib import asynccontextmanager
from typing import Optional

import ccxt
from psycopg import OperationalError, InterfaceError
from psycopg_pool import ConnectionPool
from psycopg.rows import dict_row
from fastapi import FastAPI, Header, HTTPException
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.encoders import jsonable_encoder
from pydantic import BaseModel, Field

from adaptive_engine_580 import (
    ENGINE_VERSION,
    EngineConfig,
    detect_regime,
    evaluate_strategies,
    adaptive_decision
)

# DRY-RUN isolado: sem execucao de ordens reais.
from dry_run_engine import (
    router as dry_run_router,
    initialize_dry_run_database
)


APP_NAME = "AutoTrader IA"
APP_VERSION = "5.8.2"
QUOTE = "USD"
ASSETS = ["BTC", "ETH", "ADA", "SOL"]

TIMEFRAME = os.getenv("TIMEFRAME", "15m")
INITIAL_CAPITAL_BRL = float(os.getenv("INITIAL_CAPITAL_BRL", "100"))
FEE_PERCENT = float(os.getenv("FEE_PERCENT", "0.0026"))
LIVE_FEE_ESTIMATE = float(
    os.getenv("LIVE_FEE_ESTIMATE", str(FEE_PERCENT))
)

LIVE_MAX_ORDER_USD = min(
    2.0,
    max(0.0, float(os.getenv("LIVE_MAX_ORDER_USD", "2")))
)

# Bloqueio deliberado: ordens reais permanecem desabilitadas.
LIVE_TRADING_ENABLED = (
    os.getenv("LIVE_TRADING_ENABLED", "false").lower() == "true"
)

DATABASE_URL = os.getenv("DATABASE_URL", "")
APP_TOKEN = os.getenv("APP_TOKEN", "")
KRAKEN_API_KEY = os.getenv("KRAKEN_API_KEY", "")
KRAKEN_API_SECRET = os.getenv("KRAKEN_API_SECRET", "")

RESERVE_PERCENT = 0.10
ALLOCATION_PER_ASSET = 0.225
STOP_LOSS_PERCENT = 0.02
TAKE_PROFIT_PERCENT = 0.04
COOLDOWN_MINUTES = 45
SCAN_INTERVAL_SECONDS = 60

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s:%(name)s:%(message)s"
)

logger = logging.getLogger(APP_NAME)

pool = None
monitor_task = None
monitor_running = False
monitor_stop_event = asyncio.Event()
simulation_scan_lock = asyncio.Lock()

last_scan = None
last_scan_result = []

private_exchange = None

public_exchange = ccxt.kraken({
    "enableRateLimit": True,
    "timeout": 20000
})


def now_utc():
    return datetime.now(timezone.utc)


def now_iso():
    return now_utc().isoformat()


def as_float(value, default=0.0):
    try:
        return float(value) if value is not None else default
    except (TypeError, ValueError):
        return default


def sanitize_json(value):
    """
    Converte valores nao finitos para None,
    permitindo serializacao JSON compativel com PostgreSQL.
    """
    if isinstance(value, float):
        if not math.isfinite(value):
            return None
        return value

    if isinstance(value, dict):
        return {
            key: sanitize_json(item)
            for key, item in value.items()
        }

    if isinstance(value, (list, tuple)):
        return [
            sanitize_json(item)
            for item in value
        ]

    return value


def normalize_adaptive_action(action):
    """
    Converte as acoes do motor adaptativo para
    os nomes utilizados pelo simulador principal.
    """
    value = str(action or "").strip().upper()

    mapping = {
        "BUY": "COMPRA",
        "COMPRA": "COMPRA",
        "SELL": "VENDA",
        "VENDA": "VENDA",
        "NEUTRAL": "NEUTRO",
        "NEUTRO": "NEUTRO",
        "HOLD": "NEUTRO"
    }

    return mapping.get(value, "NEUTRO")


def symbol_for(asset):
    return f"{asset}/USD"


def get_connection():
    if pool is None:
        raise RuntimeError("Banco Neon nao inicializado.")
    return pool.connection()


def db_execute(query, params=None, fetch=None):
    """
    Executa consultas no Neon.

    Leituras identificadas por fetch='one' ou fetch='all'
    podem ser repetidas uma unica vez se a conexao cair.

    Escritas nao sao repetidas automaticamente para evitar
    duplicidade em caso de resultado de commit desconhecido.
    """
    attempts = 2 if fetch in ("one", "all") else 1

    for attempt in range(attempts):
        try:
            with get_connection() as conn:
                with conn.cursor(row_factory=dict_row) as cur:
                    cur.execute(query, params or ())

                    if fetch == "one":
                        return cur.fetchone()

                    if fetch == "all":
                        return cur.fetchall()

                    return cur.rowcount

        except (OperationalError, InterfaceError) as exc:
            if attempt + 1 >= attempts:
                raise

            logger.warning(
                "Conexao Neon caiu durante leitura; "
                "tentando novamente uma vez (%s).",
                type(exc).__name__
            )


def db_transaction(callback):
    """
    Transacoes nunca recebem repeticao automatica.
    Isso evita duplicar operacoes se a conexao cair
    durante ou depois de um commit.
    """
    with get_connection() as conn:
        with conn.transaction():
            with conn.cursor(row_factory=dict_row) as cur:
                return callback(cur)


def require_token(token):
    if not APP_TOKEN:
        raise HTTPException(
            503,
            "APP_TOKEN nao configurado no Render."
        )

    if not token or token != APP_TOKEN:
        raise HTTPException(
            401,
            "APP_TOKEN ausente ou invalido."
        )


def private_client():
    global private_exchange

    if not KRAKEN_API_KEY or not KRAKEN_API_SECRET:
        raise HTTPException(
            503,
            "Credenciais Kraken nao configuradas."
        )

    if private_exchange is None:
        private_exchange = ccxt.kraken({
            "apiKey": KRAKEN_API_KEY,
            "secret": KRAKEN_API_SECRET,
            "enableRateLimit": True,
            "timeout": 25000,
            "options": {
                "adjustForTimeDifference": True
            }
        })

    return private_exchange


def get_usd_brl():
    configured = os.getenv("USD_BRL_RATE", "").strip()

    if configured and as_float(configured) > 0:
        return as_float(configured)

    for url in (
        "https://open.er-api.com/v6/latest/USD",
        "https://api.frankfurter.app/latest?from=USD&to=BRL"
    ):
        try:
            req = urllib.request.Request(
                url,
                headers={"User-Agent": f"{APP_NAME}/{APP_VERSION}"}
            )

            with urllib.request.urlopen(req, timeout=10) as response:
                data = json.loads(
                    response.read().decode("utf-8")
                )

            rate = as_float(
                data.get("rates", {}).get("BRL")
            )

            if rate > 0:
                return rate

        except Exception as exc:
            logger.warning(
                "Falha cotacao USD/BRL: %s",
                exc
            )

    raise RuntimeError(
        "Nao foi possivel obter USD/BRL para inicializar a carteira."
    )


def wallet_row():
    return db_execute(
        "SELECT * FROM wallet WHERE id=1",
        fetch="one"
    )


def get_positions():
    return db_execute(
        "SELECT * FROM positions ORDER BY opened_at",
        fetch="all"
    )


def get_sim_position(asset):
    return db_execute(
        "SELECT * FROM positions WHERE asset=%s OR symbol=%s LIMIT 1",
        (asset, symbol_for(asset)),
        "one"
    )


def get_live_position(asset):
    return db_execute(
        "SELECT * FROM live_positions WHERE asset=%s",
        (asset,),
        "one"
    )


def reconcile_simulated_history():
    def op(cur):
        cur.execute("""
            SELECT id,asset,side,price,quantity,fee,pnl,
                   gross_usd,fee_usd,net_usd,created_at
            FROM trades
            WHERE UPPER(side) IN ('COMPRA','VENDA')
            ORDER BY created_at ASC,id ASC
            FOR UPDATE
        """)

        trades = cur.fetchall()

        cur.execute(
            "SELECT trade_id FROM simulation_pnl_reconciliation"
        )

        already = {
            int(r["trade_id"])
            for r in cur.fetchall()
        }

        inventory = {}
        blocked = set()
        corrected = 0

        for t in trades:
            tid = int(t["id"])
            asset = str(t["asset"] or "").upper()
            side = str(t["side"]).upper()

            qty = as_float(t["quantity"])

            if not asset or qty <= 0:
                continue

            gross = (
                as_float(t["gross_usd"])
                or as_float(t["price"]) * qty
            )

            fee = as_float(
                t["fee_usd"]
                if t["fee_usd"] is not None
                else t["fee"]
            )

            if side == "COMPRA":
                cost = (
                    as_float(t["net_usd"])
                    or gross + fee
                )

                inventory.setdefault(asset, []).append({
                    "quantity": qty,
                    "cost": cost
                })

                continue

            if asset in blocked:
                continue

            sale_net = (
                as_float(t["net_usd"])
                or gross - fee
            )

            lots = inventory.setdefault(asset, [])
            remaining = qty
            allocated = 0.0
            allocations = []

            for lot in lots:
                if remaining <= max(1e-12, qty * 1e-10):
                    break

                available = lot["quantity"]

                if available <= 0:
                    continue

                used = min(remaining, available)
                part = lot["cost"] * used / available

                allocations.append((lot, used, part))

                allocated += part
                remaining -= used

            if remaining > max(1e-10, qty * 1e-8):
                blocked.add(asset)

                logger.warning(
                    "FIFO nao reconciliado para venda %s (%s).",
                    tid,
                    asset
                )

                continue

            new_pnl = sale_net - allocated

            for lot, used, part in allocations:
                lot["quantity"] = max(
                    0.0,
                    lot["quantity"] - used
                )

                lot["cost"] = max(
                    0.0,
                    lot["cost"] - part
                )

            if tid in already:
                continue

            stamp = now_iso()

            cur.execute("""
                UPDATE trades
                SET legacy_pnl=COALESCE(legacy_pnl,pnl),
                    pnl=%s,
                    pnl_reconciled_at=%s
                WHERE id=%s
            """, (new_pnl, stamp, tid))

            cur.execute("""
                INSERT INTO simulation_pnl_reconciliation
                (
                    trade_id,old_pnl,corrected_pnl,
                    allocated_cost_usd,sale_net_usd,reconciled_at
                )
                VALUES(%s,%s,%s,%s,%s,%s)
                ON CONFLICT(trade_id) DO NOTHING
            """, (
                tid,
                as_float(t["pnl"]),
                new_pnl,
                allocated,
                sale_net,
                stamp
            ))

            corrected += 1

        return corrected

    count = db_transaction(op)

    logger.info(
        "Reconciliacao FIFO concluida: %s venda(s) corrigida(s).",
        count
    )


def initialize_database():
    global pool

    if not DATABASE_URL:
        raise RuntimeError(
            "DATABASE_URL nao configurada."
        )

    pool = ConnectionPool(
        conninfo=DATABASE_URL,
        min_size=1,
        max_size=6,
        timeout=15,
        max_lifetime=1800,
        max_idle=300,
        reconnect_timeout=30,
        check=lambda conn: conn.execute("SELECT 1").fetchone(),
        kwargs={"row_factory": dict_row},
        open=True
    )

    pool.wait(timeout=30)

    statements = [
        """CREATE TABLE IF NOT EXISTS wallet (
            id INTEGER PRIMARY KEY,
            currency TEXT DEFAULT 'USD',
            initial_capital_brl NUMERIC,
            usd_brl_rate_at_start NUMERIC,
            initial_capital_usd NUMERIC,
            cash_usd NUMERIC,
            created_at TIMESTAMPTZ DEFAULT NOW()
        )""",

        """CREATE TABLE IF NOT EXISTS positions (
            id BIGSERIAL PRIMARY KEY,
            asset TEXT NOT NULL,
            symbol TEXT NOT NULL,
            quantity DOUBLE PRECISION NOT NULL,
            entry_price DOUBLE PRECISION NOT NULL,
            stop_price DOUBLE PRECISION NOT NULL,
            take_price DOUBLE PRECISION NOT NULL,
            invested DOUBLE PRECISION NOT NULL,
            cost_usd DOUBLE PRECISION,
            opened_at TEXT NOT NULL
        )""",

        """CREATE TABLE IF NOT EXISTS trades (
            id BIGSERIAL PRIMARY KEY,
            asset TEXT NOT NULL,
            symbol TEXT,
            side TEXT NOT NULL,
            price DOUBLE PRECISION NOT NULL,
            quantity DOUBLE PRECISION NOT NULL,
            fee DOUBLE PRECISION NOT NULL,
            pnl DOUBLE PRECISION NOT NULL,
            gross_usd DOUBLE PRECISION,
            fee_usd DOUBLE PRECISION,
            net_usd DOUBLE PRECISION,
            reason TEXT NOT NULL,
            created_at TEXT NOT NULL
        )""",

        """CREATE TABLE IF NOT EXISTS simulation_pnl_reconciliation (
            trade_id BIGINT PRIMARY KEY,
            old_pnl DOUBLE PRECISION,
            corrected_pnl DOUBLE PRECISION NOT NULL,
            allocated_cost_usd DOUBLE PRECISION NOT NULL,
            sale_net_usd DOUBLE PRECISION NOT NULL,
            reconciled_at TEXT NOT NULL
        )""",

        """CREATE TABLE IF NOT EXISTS cooldowns (
            asset TEXT NOT NULL,
            symbol TEXT,
            until_at TEXT NOT NULL,
            reason TEXT NOT NULL
        )""",

        """CREATE TABLE IF NOT EXISTS live_positions (
            asset TEXT PRIMARY KEY,
            symbol TEXT NOT NULL,
            quantity DOUBLE PRECISION NOT NULL,
            entry_price DOUBLE PRECISION NOT NULL,
            cost_usd DOUBLE PRECISION NOT NULL,
            stop_price DOUBLE PRECISION NOT NULL,
            take_price DOUBLE PRECISION NOT NULL,
            opened_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        )""",

        """CREATE TABLE IF NOT EXISTS live_orders (
            id BIGSERIAL PRIMARY KEY,
            exchange_order_id TEXT UNIQUE,
            asset TEXT NOT NULL,
            symbol TEXT NOT NULL,
            side TEXT NOT NULL,
            order_type TEXT NOT NULL,
            status TEXT NOT NULL,
            requested_usd DOUBLE PRECISION,
            requested_quantity DOUBLE PRECISION,
            filled_quantity DOUBLE PRECISION DEFAULT 0,
            average_price DOUBLE PRECISION,
            cost_usd DOUBLE PRECISION,
            fee_usd DOUBLE PRECISION,
            reason TEXT,
            raw_json JSONB,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        )""",

        """CREATE TABLE IF NOT EXISTS live_trades (
            id BIGSERIAL PRIMARY KEY,
            exchange_order_id TEXT,
            asset TEXT NOT NULL,
            symbol TEXT NOT NULL,
            side TEXT NOT NULL,
            quantity DOUBLE PRECISION NOT NULL,
            price DOUBLE PRECISION NOT NULL,
            gross_usd DOUBLE PRECISION NOT NULL,
            fee_usd DOUBLE PRECISION NOT NULL,
            net_usd DOUBLE PRECISION NOT NULL,
            realized_pnl_usd DOUBLE PRECISION,
            reason TEXT NOT NULL,
            created_at TEXT NOT NULL
        )""",

        """CREATE TABLE IF NOT EXISTS live_control (
            id INTEGER PRIMARY KEY CHECK(id=1),
            armed BOOLEAN NOT NULL DEFAULT FALSE,
            emergency_stop BOOLEAN NOT NULL DEFAULT TRUE,
            updated_at TEXT NOT NULL
        )""",

        """CREATE TABLE IF NOT EXISTS adaptive_strategy_runs (
            id BIGSERIAL PRIMARY KEY,
            asset TEXT NOT NULL,
            regime TEXT,
            selected_strategy TEXT,
            eligible BOOLEAN NOT NULL,
            report JSONB NOT NULL,
            created_at TIMESTAMPTZ DEFAULT NOW()
        )"""
    ]

    for sql in statements:
        db_execute(sql)

    migrations = [
        ("positions", "id", "BIGSERIAL"),
        ("positions", "cost_usd", "DOUBLE PRECISION"),
        ("trades", "symbol", "TEXT"),
        ("trades", "gross_usd", "DOUBLE PRECISION"),
        ("trades", "fee_usd", "DOUBLE PRECISION"),
        ("trades", "net_usd", "DOUBLE PRECISION"),
        ("trades", "legacy_pnl", "DOUBLE PRECISION"),
        ("trades", "pnl_reconciled_at", "TEXT"),
        ("cooldowns", "symbol", "TEXT")
    ]

    for table, col, typ in migrations:
        db_execute(
            f"ALTER TABLE {table} ADD COLUMN IF NOT EXISTS {col} {typ}"
        )

    for sql in [
        "UPDATE positions SET cost_usd=invested WHERE cost_usd IS NULL",
        "UPDATE positions SET symbol=asset || '/USD' WHERE symbol IS NULL AND asset IS NOT NULL",
        "UPDATE trades SET symbol=asset || '/USD' WHERE symbol IS NULL AND asset IS NOT NULL",
        "UPDATE trades SET gross_usd=price*quantity WHERE gross_usd IS NULL",
        "UPDATE trades SET fee_usd=fee WHERE fee_usd IS NULL",
        """UPDATE trades SET net_usd=CASE
           WHEN UPPER(side)='COMPRA'
           THEN gross_usd+fee_usd
           ELSE gross_usd-fee_usd
           END WHERE net_usd IS NULL""",
        "UPDATE cooldowns SET symbol=asset || '/USD' WHERE symbol IS NULL AND asset IS NOT NULL"
    ]:
        db_execute(sql)

    db_execute("""
        INSERT INTO live_control(id,armed,emergency_stop,updated_at)
        VALUES(1,FALSE,TRUE,%s)
        ON CONFLICT(id) DO NOTHING
    """, (now_iso(),))

    if not wallet_row():
        rate = get_usd_brl()
        initial = INITIAL_CAPITAL_BRL / rate

        db_execute("""
            INSERT INTO wallet(
                id,currency,initial_capital_brl,
                usd_brl_rate_at_start,initial_capital_usd,cash_usd
            )
            VALUES(1,'USD',%s,%s,%s,%s)
        """, (
            INITIAL_CAPITAL_BRL,
            rate,
            initial,
            initial
        ))

    reconcile_simulated_history()

    logger.info(
        "Neon conectado; estruturas aditivas; ledger real separado."
    )


def calculate_ema(values, period):
    if len(values) < period:
        return None

    mult = 2 / (period + 1)
    ema = sum(values[:period]) / period

    for value in values[period:]:
        ema = value * mult + ema * (1 - mult)

    return ema


def calculate_rsi(values, period=14):
    if len(values) <= period:
        return None

    changes = [
        values[i] - values[i - 1]
        for i in range(1, len(values))
    ]

    gains = [max(x, 0) for x in changes]
    losses = [abs(min(x, 0)) for x in changes]

    ag = sum(gains[:period]) / period
    al = sum(losses[:period]) / period

    for i in range(period, len(gains)):
        ag = (ag * (period - 1) + gains[i]) / period
        al = (al * (period - 1) + losses[i]) / period

    return 100.0 if al == 0 else 100 - 100 / (1 + ag / al)


def fetch_closed_candles(asset, timeframe=None, limit=230):
    rows = public_exchange.fetch_ohlcv(
        symbol_for(asset),
        timeframe=timeframe or TIMEFRAME,
        limit=limit
    )

    if len(rows) > 1:
        rows = rows[:-1]

    return [
        {
            "time": int(c[0] / 1000),
            "timestamp": int(c[0]),
            "open": float(c[1]),
            "high": float(c[2]),
            "low": float(c[3]),
            "close": float(c[4]),
            "volume": float(c[5])
        }
        for c in rows
    ]


def analyze_market(asset):
    candles = fetch_closed_candles(asset, limit=230)

    if len(candles) < 201:
        raise RuntimeError(
            "Historico insuficiente para indicadores."
        )

    closes = [c["close"] for c in candles]

    price = closes[-1]

    # Indicadores mantidos para exibicao e diagnostico.
    # EMA e RSI nao autorizam mais compras ou vendas.
    ema9 = calculate_ema(closes, 9)
    ema21 = calculate_ema(closes, 21)
    ema200 = calculate_ema(closes, 200)
    rsi = calculate_rsi(closes, 14)

    adaptive = adaptive_decision(
        candles,
        EngineConfig(fee_rate=FEE_PERCENT)
    )

    if not isinstance(adaptive, dict):
        adaptive = {
            "decision": "NEUTRO",
            "reason": "resposta_adaptativa_invalida",
            "strategy": None,
            "confidence": 0.0,
            "approved": False,
            "regime": None
        }

    # O motor 5.8.1 retorna approved e decision.
    adaptive_approved = bool(adaptive.get("approved"))

    adaptive_decision_value = normalize_adaptive_action(
        adaptive.get("decision")
    )

    # Sem aprovacao, o sinal obrigatoriamente sera neutro.
    signal = (
        adaptive_decision_value
        if adaptive_approved
        else "NEUTRO"
    )

    return {
        "asset": asset,
        "symbol": symbol_for(asset),
        "price": price,
        "ema9": ema9,
        "ema21": ema21,
        "ema200": ema200,
        "rsi": rsi,
        "signal": signal,
        "adaptive": {
            "engine_version": ENGINE_VERSION,
            "decision": adaptive.get("decision"),
            "normalized_action": signal,
            "strategy": adaptive.get("strategy"),
            "regime": adaptive.get("regime"),
            "approved": adaptive_approved,
            "eligible": adaptive_approved,
            "confidence": adaptive.get("confidence", 0.0),
            "reason": adaptive.get("reason")
        },
        "time": now_iso()
    }


def cooldown_active(asset):
    row = db_execute(
        "SELECT until_at FROM cooldowns WHERE asset=%s OR symbol=%s LIMIT 1",
        (asset, symbol_for(asset)),
        "one"
    )

    if not row:
        return False

    try:
        until = datetime.fromisoformat(
            str(row["until_at"]).replace("Z", "+00:00")
        )

        if until.tzinfo is None:
            until = until.replace(tzinfo=timezone.utc)

        return now_utc() < until

    except Exception:
        logger.warning("Cooldown invalido para %s", asset)
        return False


def simulate_buy(asset, price):
    wallet = wallet_row()

    if get_sim_position(asset):
        return {
            "status": "ignored",
            "reason": "Posicao ja aberta."
        }

    if cooldown_active(asset):
        return {
            "status": "ignored",
            "reason": "Ativo em cooldown."
        }

    initial = as_float(wallet["initial_capital_usd"])
    cash = as_float(wallet["cash_usd"])

    spend = min(
        max(0, cash - initial * RESERVE_PERCENT),
        initial * ALLOCATION_PER_ASSET
    )

    fee = spend * FEE_PERCENT
    gross = spend * (1 - FEE_PERCENT)

    if spend <= 0 or gross <= 0 or price <= 0:
        return {
            "status": "ignored",
            "reason": "Saldo insuficiente ou preco invalido."
        }

    qty = gross / price
    stop = price * (1 - STOP_LOSS_PERCENT)
    take = price * (1 + TAKE_PROFIT_PERCENT)

    def op(cur):
        cur.execute("""
            INSERT INTO positions(
                asset,symbol,quantity,entry_price,
                stop_price,take_price,invested,cost_usd,opened_at
            )
            VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s)
        """, (
            asset,
            symbol_for(asset),
            qty,
            price,
            stop,
            take,
            spend,
            spend,
            now_iso()
        ))

        cur.execute(
            "UPDATE wallet SET cash_usd=cash_usd-%s WHERE id=1",
            (spend,)
        )

        cur.execute("""
            INSERT INTO trades(
                asset,symbol,side,price,quantity,fee,pnl,
                gross_usd,fee_usd,net_usd,reason,created_at
            )
            VALUES(%s,%s,'COMPRA',%s,%s,%s,0,%s,%s,%s,'SINAL_COMPRA',%s)
        """, (
            asset,
            symbol_for(asset),
            price,
            qty,
            fee,
            gross,
            fee,
            spend,
            now_iso()
        ))

        cur.execute(
            "DELETE FROM cooldowns WHERE asset=%s OR symbol=%s",
            (asset, symbol_for(asset))
        )

    db_transaction(op)

    return {
        "status": "success",
        "side": "COMPRA_SIMULADA",
        "symbol": symbol_for(asset),
        "quantity": qty,
        "gross_usd": gross,
        "fee_usd": fee,
        "total_cost_usd": spend,
        "realized_pnl_usd": 0.0
    }


def simulate_sell(asset, price, reason):
    pos = get_sim_position(asset)

    if not pos:
        return {
            "status": "ignored",
            "reason": "Posicao nao encontrada."
        }

    qty = as_float(pos["quantity"])
    gross = qty * price

    fee = gross * FEE_PERCENT
    net = gross * (1 - FEE_PERCENT)

    cost = as_float(
        pos.get("cost_usd") or pos.get("invested")
    )

    pnl = net - cost

    def op(cur):
        cur.execute(
            "UPDATE wallet SET cash_usd=cash_usd+%s WHERE id=1",
            (net,)
        )

        cur.execute(
            "DELETE FROM positions WHERE asset=%s OR symbol=%s",
            (asset, symbol_for(asset))
        )

        cur.execute("""
            INSERT INTO trades(
                asset,symbol,side,price,quantity,fee,pnl,
                gross_usd,fee_usd,net_usd,reason,created_at
            )
            VALUES(%s,%s,'VENDA',%s,%s,%s,%s,%s,%s,%s,%s,%s)
        """, (
            asset,
            symbol_for(asset),
            price,
            qty,
            fee,
            pnl,
            gross,
            fee,
            net,
            reason,
            now_iso()
        ))

        if reason == "STOP LOSS":
            until = (
                now_utc() + timedelta(minutes=COOLDOWN_MINUTES)
            ).isoformat()

            cur.execute(
                "DELETE FROM cooldowns WHERE asset=%s OR symbol=%s",
                (asset, symbol_for(asset))
            )

            cur.execute("""
                INSERT INTO cooldowns(asset,symbol,until_at,reason)
                VALUES(%s,%s,%s,%s)
            """, (
                asset,
                symbol_for(asset),
                until,
                reason
            ))

    db_transaction(op)

    return {
        "status": "success",
        "side": "VENDA_SIMULADA",
        "symbol": symbol_for(asset),
        "net_usd": net,
        "realized_pnl_usd": pnl,
        "reason": reason
    }


def process_sim_signal(result):
    asset = result["asset"]
    price = as_float(result["price"])

    # Segunda camada de seguranca:
    # somente uma decisao aprovada pode gerar sinal operacional.
    adaptive = result.get("adaptive") or {}

    approved = bool(adaptive.get("approved"))

    signal = (
        normalize_adaptive_action(
            adaptive.get("decision")
        )
        if approved
        else "NEUTRO"
    )

    pos = get_sim_position(asset)

    # As protecoes de saida continuam funcionando mesmo
    # quando nenhuma estrategia nova esta aprovada.
    if pos:
        entry = as_float(pos["entry_price"])

        change = (
            (price - entry) / entry
            if entry else 0
        )

        if change <= -STOP_LOSS_PERCENT:
            return simulate_sell(asset, price, "STOP LOSS")

        if change >= TAKE_PROFIT_PERCENT:
            return simulate_sell(asset, price, "TAKE PROFIT")

        # Venda por sinal somente se o motor aprovou.
        if approved and signal == "VENDA":
            return simulate_sell(asset, price, "SINAL_VENDA")

        return {
            "status": "holding",
            "symbol": symbol_for(asset),
            "change_percent": change * 100,
            "adaptive_approved": approved
        }

    # Compra somente com aprovacao explicita do motor.
    if approved and signal == "COMPRA":
        return simulate_buy(asset, price)

    return {
        "status": "waiting",
        "signal": signal,
        "adaptive_approved": approved,
        "reason": adaptive.get("reason")
    }


def scan_simulation():
    global last_scan, last_scan_result

    results = []

    for asset in ASSETS:
        try:
            item = analyze_market(asset)
            item["operation"] = process_sim_signal(item)
            results.append(item)

        except Exception as exc:
            logger.exception("Erro simulacao %s", asset)

            results.append({
                "asset": asset,
                "symbol": symbol_for(asset),
                "signal": "ERRO",
                "error": str(exc),
                "time": now_iso()
            })

    last_scan = now_iso()
    last_scan_result = results

    return results


async def run_simulation_scan(source="manual"):
    async with simulation_scan_lock:
        logger.info(
            "Ciclo de simulacao iniciado. origem=%s",
            source
        )

        results = await asyncio.to_thread(scan_simulation)

        errors = sum(
            1 for item in results
            if item.get("signal") == "ERRO"
        )

        logger.info(
            "Ciclo concluido. origem=%s ativos=%s erros=%s last_scan=%s",
            source,
            len(results),
            errors,
            last_scan
        )

        return results


async def simulation_monitor():
    global monitor_running

    logger.info("Monitor de simulacao iniciado.")

    try:
        while not monitor_stop_event.is_set():
            try:
                await run_simulation_scan("automatico")

            except Exception:
                logger.exception(
                    "Erro no monitor; nova tentativa no proximo ciclo."
                )

            try:
                await asyncio.wait_for(
                    monitor_stop_event.wait(),
                    timeout=SCAN_INTERVAL_SECONDS
                )

            except asyncio.TimeoutError:
                pass

    except asyncio.CancelledError:
        raise

    finally:
        monitor_running = False
        logger.info("Monitor finalizado.")


def read_live_control():
    return db_execute(
        "SELECT * FROM live_control WHERE id=1",
        fetch="one"
    ) or {
        "armed": False,
        "emergency_stop": True
    }


def set_live_control(armed, emergency):
    db_execute("""
        UPDATE live_control
        SET armed=%s,emergency_stop=%s,updated_at=%s
        WHERE id=1
    """, (
        armed,
        emergency,
        now_iso()
    ))


def ensure_live_armed():
    ctl = read_live_control()

    if not LIVE_TRADING_ENABLED:
        raise HTTPException(
            403,
            "LIVE_TRADING_ENABLED=false; ordens reais bloqueadas."
        )

    if not ctl["armed"] or ctl["emergency_stop"]:
        raise HTTPException(
            403,
            "Modulo real desarmado ou parada de emergencia ativa."
        )

    raise HTTPException(
        403,
        "Execucao real desabilitada nesta compilacao 5.8.2."
    )


def free_balance(balance, currency):
    return as_float(
        (balance.get("free") or {}).get(currency)
    )


def execute_live_order(*args, **kwargs):
    ensure_live_armed()


@asynccontextmanager
async def lifespan(app):
    global monitor_running

    initialize_database()

    # Banco DRY-RUN independente.
    initialize_dry_run_database()

    try:
        yield

    finally:
        monitor_stop_event.set()
        monitor_running = False

        if monitor_task and not monitor_task.done():
            monitor_task.cancel()

            try:
                await monitor_task

            except asyncio.CancelledError:
                pass

        if pool:
            pool.close()


app = FastAPI(
    title=APP_NAME,
    version=APP_VERSION,
    lifespan=lifespan
)

app.include_router(dry_run_router)


class LiveOrderRequest(BaseModel):
    asset: str
    side: str
    amount_usd: Optional[float] = Field(
        default=2,
        gt=0,
        le=2
    )


@app.get("/", response_class=HTMLResponse)
def home():
    return f"""
    <!doctype html>
    <html>
    <head>
        <meta charset='utf-8'>
        <title>{APP_NAME} {APP_VERSION}</title>
    </head>
    <body>
        <h1>{APP_NAME} {APP_VERSION}</h1>
        <p>Backend operacional. Abra /app52 para o painel.</p>
    </body>
    </html>
    """


@app.get("/api/health")
def health():
    wallet = wallet_row()

    return {
        "status": "online",
        "app": APP_NAME,
        "version": APP_VERSION,
        "database": (
            "connected"
            if wallet
            else "connected_wallet_missing"
        ),
        "live_trading_env_enabled": LIVE_TRADING_ENABLED,
        "time": now_iso()
    }


@app.get("/api/status")
def status():
    ctl = read_live_control()

    return {
        "app": APP_NAME,
        "version": APP_VERSION,
        "exchange": "Kraken",
        "market_type": "Spot",
        "quote_currency": QUOTE,
        "assets": ASSETS,
        "timeframe": TIMEFRAME,
        "simulation_running": monitor_running,
        "simulation_enabled": True,
        "live_trading_env_enabled": LIVE_TRADING_ENABLED,
        "live_armed": bool(ctl["armed"]),
        "emergency_stop": bool(ctl["emergency_stop"]),
        "live_max_order_usd": LIVE_MAX_ORDER_USD,
        "orders_enabled": False,
        "last_scan": last_scan,
        "app_token_configured": bool(APP_TOKEN),
        "adaptive_engine_version": ENGINE_VERSION
    }


@app.get("/api/markets")
def markets():
    if last_scan_result:
        return last_scan_result

    return [
        analyze_market(a)
        for a in ASSETS
    ]


@app.post("/api/scan")
async def scan(
    x_app_token: Optional[str] = Header(default=None)
):
    require_token(x_app_token)

    results = await run_simulation_scan("manual")

    return {
        "status": "success",
        "count": len(results),
        "results": results,
        "time": last_scan
    }


@app.post("/api/start")
async def start(
    x_app_token: Optional[str] = Header(default=None)
):
    global monitor_running, monitor_task

    require_token(x_app_token)

    if monitor_task and not monitor_task.done():
        monitor_running = True

        return {
            "status": "already_running",
            "mode": "simulation_only",
            "live_orders": False
        }

    monitor_stop_event.clear()
    monitor_running = True

    monitor_task = asyncio.create_task(
        simulation_monitor(),
        name="autotrader-simulation-monitor"
    )

    return {
        "status": "started",
        "mode": "simulation_only",
        "live_orders": False
    }


@app.post("/api/stop")
async def stop(
    x_app_token: Optional[str] = Header(default=None)
):
    global monitor_running

    require_token(x_app_token)

    monitor_running = False
    monitor_stop_event.set()

    if monitor_task and not monitor_task.done():
        await monitor_task

    return {
        "status": "stopped",
        "live_orders_affected": False
    }


@app.get("/api/simulation")
def simulation():
    wallet = wallet_row()

    if not wallet:
        raise HTTPException(
            503,
            "Carteira simulada nao inicializada."
        )

    cash = as_float(wallet["cash_usd"])
    initial = as_float(wallet["initial_capital_usd"])

    gross_total = 0.0
    fee_total = 0.0

    details = []
    errors = []

    for p in get_positions():
        sym = p.get("symbol") or symbol_for(p["asset"])
        qty = as_float(p["quantity"])
        cost = as_float(
            p.get("cost_usd") or p.get("invested")
        )

        try:
            price = as_float(
                public_exchange.fetch_ticker(sym).get("last")
            )

            if price <= 0:
                raise RuntimeError("Preco invalido")

            gross = qty * price
            fee = qty * price * FEE_PERCENT

            gross_total += gross
            fee_total += fee

            details.append({
                "asset": p["asset"],
                "symbol": sym,
                "quantity": qty,
                "entry_price": as_float(p["entry_price"]),
                "cost_usd": cost,
                "current_price": price,
                "gross_usd": gross,
                "estimated_sell_fee_usd": fee,
                "net_usd": gross - fee
            })

        except Exception as exc:
            errors.append(f"{sym}: {exc}")

            details.append({
                "asset": p["asset"],
                "symbol": sym,
                "quantity": qty,
                "cost_usd": cost,
                "valuation_error": str(exc)
            })

    complete = not errors

    equity = (
        cash + gross_total - fee_total
        if complete else None
    )

    profit = (
        equity - initial
        if complete else None
    )

    return {
        "currency": QUOTE,
        "initial_capital_brl": as_float(
            wallet.get("initial_capital_brl")
        ),
        "usd_brl_rate_at_start": as_float(
            wallet.get("usd_brl_rate_at_start")
        ),
        "initial_capital_usd": initial,
        "cash_usd": cash,
        "gross_positions_usd": gross_total,
        "estimated_sell_fees_usd": fee_total,
        "equity_usd": equity,
        "profit_usd": profit,
        "profit_percent": (
            profit / initial * 100
            if complete and initial else None
        ),
        "valuation_complete": complete,
        "valuation_errors": errors,
        "positions": details,
        "time": now_iso()
    }


@app.get("/api/history")
def history():
    return jsonable_encoder({
        "trades": db_execute("""
            SELECT *,
                CASE
                    WHEN UPPER(side)='COMPRA' THEN 0.0
                    ELSE pnl
                END AS realized_pnl_usd
            FROM trades
            ORDER BY id DESC
            LIMIT 100
        """, fetch="all"),

        "positions": get_positions(),

        "live_trades": db_execute(
            "SELECT * FROM live_trades ORDER BY id DESC LIMIT 100",
            fetch="all"
        ),

        "live_positions": db_execute(
            "SELECT * FROM live_positions ORDER BY asset",
            fetch="all"
        ),

        "live_orders": db_execute(
            "SELECT * FROM live_orders ORDER BY id DESC LIMIT 100",
            fetch="all"
        )
    })


@app.get("/api/account")
def account(
    x_app_token: Optional[str] = Header(default=None)
):
    require_token(x_app_token)

    try:
        bal = private_client().fetch_balance()

        return {
            "exchange": "Kraken",
            "mode": "read_only",
            "free_balances": bal.get("free", {}),
            "total_balances": bal.get("total", {}),
            "time": now_iso()
        }

    except HTTPException:
        raise

    except Exception:
        logger.exception("Falha ao consultar conta Kraken")

        raise HTTPException(
            502,
            "Falha ao consultar Kraken. Verifique as credenciais e permissoes."
        )


# Diagnostico privado somente leitura.
# Nao cria, altera ou cancela ordens.

@app.get("/api/live/preflight")
def live_preflight(
    x_app_token: Optional[str] = Header(default=None)
):
    require_token(x_app_token)

    result = {
        "app_version": APP_VERSION,
        "exchange": "Kraken",
        "mode": "READ_ONLY",
        "orders_enabled": False,
        "checks": {
            "private_api_connection": "NOT_TESTED",
            "balance_permission": "NOT_TESTED",
            "order_execution": "NOT_TESTED",
            "withdrawals": "NOT_TESTED"
        },
        "time": now_iso()
    }

    try:
        exchange = private_client()

        balance = exchange.fetch_balance()

        usd_free = free_balance(balance, "USD")
        usd_total = as_float(
            (balance.get("total") or {}).get("USD")
        )

        result["checks"]["private_api_connection"] = "OK"
        result["checks"]["balance_permission"] = "OK"

        result["account"] = {
            "currency": "USD",
            "usd_available": usd_free,
            "usd_total": usd_total
        }

        result["status"] = "READ_ONLY_OK"

        result["message"] = (
            "Conexao privada confirmada. "
            "Nenhuma ordem foi enviada."
        )

        return result

    except HTTPException:
        raise

    except Exception:
        logger.exception("Falha no preflight Kraken")

        raise HTTPException(
            502,
            "Falha na verificacao somente leitura da Kraken."
        )


@app.get("/api/live/status")
def live_status(
    x_app_token: Optional[str] = Header(default=None)
):
    require_token(x_app_token)

    ctl = read_live_control()

    return {
        "environment_enabled": LIVE_TRADING_ENABLED,
        "armed": ctl["armed"],
        "emergency_stop": ctl["emergency_stop"],
        "max_order_usd": LIVE_MAX_ORDER_USD,
        "orders_enabled": False,
        "positions": db_execute(
            "SELECT * FROM live_positions ORDER BY asset",
            fetch="all"
        ),
        "recent_orders": db_execute(
            "SELECT * FROM live_orders ORDER BY id DESC LIMIT 20",
            fetch="all"
        )
    }


@app.post("/api/live/arm")
def live_arm(
    x_app_token: Optional[str] = Header(default=None)
):
    require_token(x_app_token)

    raise HTTPException(
        403,
        "Modulo de ordens reais permanece bloqueado na versao 5.8.2."
    )


@app.post("/api/live/disarm")
def live_disarm(
    x_app_token: Optional[str] = Header(default=None)
):
    require_token(x_app_token)

    set_live_control(False, True)

    return {
        "status": "disarmed",
        "emergency_stop": True
    }


@app.post("/api/live/emergency-stop")
def emergency_stop(
    x_app_token: Optional[str] = Header(default=None)
):
    require_token(x_app_token)

    set_live_control(False, True)

    return {
        "status": "emergency_stop_active",
        "new_orders_blocked": True
    }


@app.post("/api/live/order")
def live_order(
    request: LiveOrderRequest,
    x_app_token: Optional[str] = Header(default=None)
):
    require_token(x_app_token)

    raise HTTPException(
        403,
        "Ordens reais bloqueadas nesta versao. Use a simulacao."
    )


@app.get("/api/backup")
def backup(
    x_app_token: Optional[str] = Header(default=None)
):
    require_token(x_app_token)

    data = {
        "app": APP_NAME,
        "version": APP_VERSION,
        "wallet": wallet_row(),

        "positions": db_execute(
            "SELECT * FROM positions ORDER BY opened_at",
            fetch="all"
        ),

        "trades": db_execute(
            "SELECT * FROM trades ORDER BY id",
            fetch="all"
        ),

        "cooldowns": db_execute(
            "SELECT * FROM cooldowns",
            fetch="all"
        ),

        "live_positions": db_execute(
            "SELECT * FROM live_positions",
            fetch="all"
        ),

        "live_orders": db_execute(
            "SELECT * FROM live_orders ORDER BY id",
            fetch="all"
        ),

        "live_trades": db_execute(
            "SELECT * FROM live_trades ORDER BY id",
            fetch="all"
        ),

        "backup_time": now_iso()
    }

    return JSONResponse(
        content=jsonable_encoder(data),
        headers={
            "Content-Disposition":
            "attachment; filename=autotrader-v5-8-2-backup.json"
        }
    )


@app.post("/api/reset-simulation")
def reset_simulation(
    x_app_token: Optional[str] = Header(default=None)
):
    require_token(x_app_token)

    raise HTTPException(
        403,
        "Reset desativado para proteger carteira e historico."
    )


@app.post("/api/order")
def old_order():
    raise HTTPException(
        403,
        "Rota antiga bloqueada."
    )


@app.get("/app52", response_class=HTMLResponse)
def home_v52():
    path = os.path.join(
        os.path.dirname(__file__),
        "dashboard_v52.html"
    )

    try:
        with open(path, "r", encoding="utf-8") as f:
            return HTMLResponse(f.read())

    except OSError:
        raise HTTPException(
            500,
            "Painel dashboard_v52.html nao encontrado."
        )


@app.get("/api/candles/{asset}")
def get_candles(
    asset: str,
    timeframe: str = "15m",
    limit: int = 200
):
    asset = asset.upper().strip()

    allowed = ["5m", "15m", "1h", "4h", "1d"]

    if asset not in ASSETS:
        raise HTTPException(
            400,
            "Ativo nao permitido."
        )

    if timeframe not in allowed:
        raise HTTPException(
            400,
            "Periodo grafico nao permitido."
        )

    limit = max(30, min(limit, 500))

    try:
        candles = public_exchange.fetch_ohlcv(
            symbol_for(asset),
            timeframe=timeframe,
            limit=limit
        )

        return {
            "asset": asset,
            "symbol": symbol_for(asset),
            "timeframe": timeframe,
            "count": len(candles),

            "candles": [
                {
                    "time": int(c[0] / 1000),
                    "timestamp": int(c[0]),
                    "open": float(c[1]),
                    "high": float(c[2]),
                    "low": float(c[3]),
                    "close": float(c[4]),
                    "volume": float(c[5])
                }
                for c in candles
            ],

            "source": "Kraken",
            "time": now_iso()
        }

    except Exception as exc:
        logger.exception("Erro candles %s", asset)

        raise HTTPException(
            502,
            f"Falha ao consultar candles da Kraken: {exc}"
        )


@app.get("/api/adaptive/status")
def adaptive_status():
    output = []

    for asset in ASSETS:
        try:
            candles = fetch_closed_candles(
                asset,
                limit=500
            )

            config = EngineConfig(fee_rate=FEE_PERCENT)

            report = evaluate_strategies(
                candles,
                config
            )

            decision = adaptive_decision(
                candles,
                config
            )

            regime = detect_regime(candles)

            row = sanitize_json({
                "asset": asset,
                "regime": regime,
                "decision": decision,
                "evaluation": report
            })

            # O engine retorna best_strategy e approved.
            # Os nomes antigos selected_strategy/eligible
            # nao fazem parte do schema atual.
            selected_strategy = report.get("best_strategy")
            eligible = bool(report.get("approved"))

            db_execute("""
                INSERT INTO adaptive_strategy_runs(
                    asset,regime,selected_strategy,eligible,report
                )
                VALUES(%s,%s,%s,%s,%s::jsonb)
            """, (
                asset,
                regime.get("regime")
                if isinstance(regime, dict)
                else str(regime),
                selected_strategy,
                eligible,
                json.dumps(
                    row,
                    default=str,
                    allow_nan=False
                )
            ))

            output.append(row)

        except Exception as exc:
            logger.exception(
                "Erro na analise adaptativa de %s",
                asset
            )

            output.append({
                "asset": asset,
                "error": str(exc)
            })

    return {
        "engine_version": ENGINE_VERSION,
        "results": output,
        "warning": (
            "Backtest historico nao garante resultados futuros; "
            "diagnostico nao envia ordens."
        )
    }


@app.get("/api/adaptive/history")
def adaptive_history():
    return db_execute(
        "SELECT * FROM adaptive_strategy_runs ORDER BY id DESC LIMIT 40",
        fetch="all"
    )
