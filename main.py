import os
import json
import math
import hmac
import asyncio
import logging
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

from adaptive_engine_590 import (
    ENGINE_VERSION,
    EngineConfig,
    detect_regime,
    evaluate_strategies,
    adaptive_decision
)

from dry_run_engine import (
    router as dry_run_router,
    initialize_dry_run_database
)

APP_NAME = "AutoTrader IA"
APP_VERSION = "5.9.0"
QUOTE = "USD"
ASSETS = ["BTC", "ETH", "ADA", "SOL"]

TIMEFRAME = os.getenv("TIMEFRAME", "15m")
INITIAL_CAPITAL_BRL = float(os.getenv("INITIAL_CAPITAL_BRL", "100"))
FEE_PERCENT = float(os.getenv("FEE_PERCENT", "0.0026"))

# PADRONIZAÇÃO: scanner e diagnóstico utilizam 500 candles.
ANALYSIS_CANDLE_LIMIT = 500

# TRAVA PERMANENTE: esta compilacao nao permite trading real.
LIVE_TRADING_ENABLED = False
LIVE_MAX_ORDER_USD = 0.0

DATABASE_URL = os.getenv("DATABASE_URL", "")
APP_TOKEN = os.getenv("APP_TOKEN", "")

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

# Somente API publica da Kraken. Nenhuma credencial privada e utilizada.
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
        result = float(value) if value is not None else default
        return result if math.isfinite(result) else default
    except (TypeError, ValueError, OverflowError):
        return default


def sanitize_json(value):
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    if isinstance(value, dict):
        return {key: sanitize_json(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [sanitize_json(item) for item in value]
    return value


def normalize_adaptive_action(action):
    value = str(action or "").strip().upper()
    return {
        "BUY": "COMPRA",
        "COMPRA": "COMPRA",
        "SELL": "VENDA",
        "VENDA": "VENDA",
        "NEUTRAL": "NEUTRO",
        "NEUTRO": "NEUTRO",
        "HOLD": "NEUTRO"
    }.get(value, "NEUTRO")


def symbol_for(asset):
    return f"{asset}/USD"


def get_connection():
    if pool is None:
        raise RuntimeError("Banco Neon nao inicializado.")
    return pool.connection()


def db_execute(query, params=None, fetch=None):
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
        except (OperationalError, InterfaceError):
            if attempt + 1 >= attempts:
                raise
            logger.warning(
                "Conexao Neon caiu durante leitura; repetindo uma vez."
            )


def db_transaction(callback):
    with get_connection() as conn:
        with conn.transaction():
            with conn.cursor(row_factory=dict_row) as cur:
                return callback(cur)


def require_token(token):
    if not APP_TOKEN:
        raise HTTPException(503, "APP_TOKEN nao configurado no Render.")
    if not token or not hmac.compare_digest(str(token), APP_TOKEN):
        raise HTTPException(401, "APP_TOKEN ausente ou invalido.")


def get_usd_brl():
    """
    Utiliza somente uma cotacao informada pelo operador.
    Nao consulta servicos externos de cambio.
    """
    configured = os.getenv("USD_BRL_RATE", "").strip()
    rate = as_float(configured)

    if rate <= 0:
        raise RuntimeError(
            "Configure USD_BRL_RATE no ambiente antes da inicializacao "
            "da carteira simulada."
        )

    return rate


def wallet_row():
    return db_execute("SELECT * FROM wallet WHERE id=1", fetch="one")


def get_positions():
    return db_execute(
        "SELECT * FROM positions ORDER BY opened_at",
        fetch="all"
    )


def get_sim_position(asset):
    return db_execute(
        """
        SELECT * FROM positions
        WHERE asset=%s OR symbol=%s
        ORDER BY id LIMIT 1
        """,
        (asset, symbol_for(asset)),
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
            int(r["trade_id"]) for r in cur.fetchall()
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
                cost = as_float(t["net_usd"]) or gross + fee
                inventory.setdefault(asset, []).append({
                    "quantity": qty,
                    "cost": cost
                })
                continue

            if asset in blocked:
                continue

            sale_net = as_float(t["net_usd"]) or gross - fee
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
                    tid, asset
                )
                continue

            new_pnl = sale_net - allocated

            for lot, used, part in allocations:
                lot["quantity"] = max(
                    0.0, lot["quantity"] - used
                )
                lot["cost"] = max(0.0, lot["cost"] - part)

            if tid in already:
                continue

            stamp = now_iso()

            cur.execute("""
                UPDATE trades
                SET legacy_pnl=COALESCE(legacy_pnl,pnl),
                    pnl=%s,pnl_reconciled_at=%s
                WHERE id=%s
            """, (new_pnl, stamp, tid))

            cur.execute("""
                INSERT INTO simulation_pnl_reconciliation
                (trade_id,old_pnl,corrected_pnl,allocated_cost_usd,
                 sale_net_usd,reconciled_at)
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
        raise RuntimeError("DATABASE_URL nao configurada.")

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
        """UPDATE positions SET symbol=asset || '/USD'
           WHERE symbol IS NULL AND asset IS NOT NULL""",
        """UPDATE trades SET symbol=asset || '/USD'
           WHERE symbol IS NULL AND asset IS NOT NULL""",
        """UPDATE trades SET gross_usd=price*quantity
           WHERE gross_usd IS NULL""",
        """UPDATE trades SET fee_usd=fee
           WHERE fee_usd IS NULL""",
        """UPDATE trades SET net_usd=CASE
           WHEN UPPER(side)='COMPRA'
           THEN gross_usd+fee_usd
           ELSE gross_usd-fee_usd END
           WHERE net_usd IS NULL""",
        """UPDATE cooldowns SET symbol=asset || '/USD'
           WHERE symbol IS NULL AND asset IS NOT NULL"""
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
        "Neon conectado; migracoes aditivas; "
        "historico preservado; trading real bloqueado."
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


# PADRONIZAÇÃO: por padrão, busca 500 candles na Kraken.
def fetch_closed_candles(
    asset,
    timeframe=None,
    limit=ANALYSIS_CANDLE_LIMIT
):
    rows = public_exchange.fetch_ohlcv(
        symbol_for(asset),
        timeframe=timeframe or TIMEFRAME,
        limit=limit
    )

    # Descarta o candle ainda em formacao.
    if len(rows) > 1:
        rows = rows[:-1]

    return [{
        "time": int(c[0] / 1000),
        "timestamp": int(c[0]),
        "open": float(c[1]),
        "high": float(c[2]),
        "low": float(c[3]),
        "close": float(c[4]),
        "volume": float(c[5])
    } for c in rows]


def analyze_market(asset):
    # PADRONIZAÇÃO: scanner principal usa os mesmos 500 do DRY-RUN.
    candles = fetch_closed_candles(
        asset,
        limit=ANALYSIS_CANDLE_LIMIT
    )

    if len(candles) < 201:
        raise RuntimeError(
            "Historico insuficiente para indicadores."
        )

    closes = [c["close"] for c in candles]
    price = closes[-1]

    ema9 = calculate_ema(closes, 9)
    ema21 = calculate_ema(closes, 21)
    ema200 = calculate_ema(closes, 200)
    rsi = calculate_rsi(closes, 14)

    config = EngineConfig(fee_rate=FEE_PERCENT)
    adaptive = adaptive_decision(candles, config)

    if not isinstance(adaptive, dict):
        adaptive = {
            "decision": "NEUTRO",
            "reason": "resposta_adaptativa_invalida",
            "strategy": None,
            "confidence": 0.0,
            "approved": False,
            "regime": None
        }

    approved = adaptive.get("approved") is True
    action = normalize_adaptive_action(
        adaptive.get("decision")
    )
    signal = action if approved else "NEUTRO"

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
            "approved": approved,
            "eligible": approved,
            "confidence": adaptive.get("confidence", 0.0),
            "reason": adaptive.get("reason")
        },
        "time": now_iso()
    }


def cooldown_active(asset):
    row = db_execute(
        """
        SELECT until_at FROM cooldowns
        WHERE asset=%s OR symbol=%s
        ORDER BY until_at DESC LIMIT 1
        """,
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
    if not math.isfinite(price) or price <= 0:
        return {
            "status": "ignored",
            "reason": "Preco invalido."
        }

    def op(cur):
        cur.execute(
            "SELECT * FROM wallet WHERE id=1 FOR UPDATE"
        )
        wallet = cur.fetchone()

        if not wallet:
            raise RuntimeError(
                "Carteira simulada nao inicializada."
            )

        cur.execute(
            """
            SELECT id FROM positions
            WHERE asset=%s OR symbol=%s LIMIT 1
            """,
            (asset, symbol_for(asset))
        )

        if cur.fetchone():
            return {
                "status": "ignored",
                "reason": "Posicao ja aberta."
            }

        cur.execute(
            """
            SELECT until_at FROM cooldowns
            WHERE asset=%s OR symbol=%s
            ORDER BY until_at DESC LIMIT 1
            """,
            (asset, symbol_for(asset))
        )

        cooldown = cur.fetchone()

        if cooldown:
            try:
                until = datetime.fromisoformat(
                    str(cooldown["until_at"]).replace("Z", "+00:00")
                )

                if until.tzinfo is None:
                    until = until.replace(tzinfo=timezone.utc)

                if now_utc() < until:
                    return {
                        "status": "ignored",
                        "reason": "Ativo em cooldown."
                    }

            except Exception:
                logger.warning(
                    "Cooldown invalido para %s",
                    asset
                )

        initial = as_float(wallet["initial_capital_usd"])
        cash = as_float(wallet["cash_usd"])

        spend = min(
            max(0.0, cash - initial * RESERVE_PERCENT),
            initial * ALLOCATION_PER_ASSET
        )

        fee = spend * FEE_PERCENT
        gross = spend - fee

        if spend <= 0 or gross <= 0:
            return {
                "status": "ignored",
                "reason": "Saldo insuficiente ou valor invalido."
            }

        qty = gross / price
        stop = price * (1 - STOP_LOSS_PERCENT)
        take = price * (1 + TAKE_PROFIT_PERCENT)
        stamp = now_iso()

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
            stamp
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
            VALUES(
                %s,%s,'COMPRA',%s,%s,%s,0,
                %s,%s,%s,'SINAL_COMPRA',%s
            )
        """, (
            asset,
            symbol_for(asset),
            price,
            qty,
            fee,
            gross,
            fee,
            spend,
            stamp
        ))

        cur.execute(
            "DELETE FROM cooldowns WHERE asset=%s OR symbol=%s",
            (asset, symbol_for(asset))
        )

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

    return db_transaction(op)


def simulate_sell(asset, price, reason):
    if not math.isfinite(price) or price <= 0:
        return {
            "status": "ignored",
            "reason": "Preco de venda invalido."
        }

    def op(cur):
        cur.execute(
            "SELECT id FROM wallet WHERE id=1 FOR UPDATE"
        )

        if not cur.fetchone():
            raise RuntimeError(
                "Carteira simulada nao inicializada."
            )

        cur.execute("""
            SELECT * FROM positions
            WHERE asset=%s OR symbol=%s
            ORDER BY id LIMIT 1 FOR UPDATE
        """, (asset, symbol_for(asset)))

        pos = cur.fetchone()

        if not pos:
            return {
                "status": "ignored",
                "reason": "Posicao nao encontrada."
            }

        qty = as_float(pos["quantity"])

        if qty <= 0:
            return {
                "status": "ignored",
                "reason": "Quantidade da posicao invalida."
            }

        gross = qty * price
        fee = gross * FEE_PERCENT
        net = gross - fee

        cost = as_float(
            pos.get("cost_usd") or pos.get("invested")
        )

        pnl = net - cost
        stamp = now_iso()

        cur.execute(
            "UPDATE wallet SET cash_usd=cash_usd+%s WHERE id=1",
            (net,)
        )

        cur.execute(
            "DELETE FROM positions WHERE id=%s",
            (pos["id"],)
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
            stamp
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

        return {
            "status": "success",
            "side": "VENDA_SIMULADA",
            "symbol": symbol_for(asset),
            "gross_usd": gross,
            "fee_usd": fee,
            "net_usd": net,
            "realized_pnl_usd": pnl,
            "reason": reason
        }

    return db_transaction(op)


def process_sim_signal(result):
    asset = result["asset"]
    price = as_float(result["price"])
    adaptive = result.get("adaptive") or {}

    approved = adaptive.get("approved") is True

    signal = (
        normalize_adaptive_action(adaptive.get("decision"))
        if approved else "NEUTRO"
    )

    pos = get_sim_position(asset)

    if pos:
        entry = as_float(pos["entry_price"])
        change = (
            (price - entry) / entry
            if entry > 0 else 0.0
        )

        if change <= -STOP_LOSS_PERCENT:
            return simulate_sell(asset, price, "STOP LOSS")

        if change >= TAKE_PROFIT_PERCENT:
            return simulate_sell(asset, price, "TAKE PROFIT")

        if approved and signal == "VENDA":
            return simulate_sell(asset, price, "SINAL_VENDA")

        return {
            "status": "holding",
            "symbol": symbol_for(asset),
            "change_percent": change * 100,
            "adaptive_approved": approved
        }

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
    # Somente permite desarmar e ativar a parada de emergencia.
    if armed is not False or emergency is not True:
        raise HTTPException(
            403,
            "O controle de trading real e permanentemente bloqueado."
        )

    db_execute("""
        UPDATE live_control
        SET armed=FALSE,emergency_stop=TRUE,updated_at=%s
        WHERE id=1
    """, (now_iso(),))


def ensure_live_armed():
    raise HTTPException(
        403,
        "Trading real permanentemente bloqueado na versao 5.9.0."
    )


def execute_live_order(*args, **kwargs):
    ensure_live_armed()


@asynccontextmanager
async def lifespan(app):
    global monitor_running, pool

    initialize_database()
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
            pool = None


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
    return f"""<!doctype html>
    <html>
    <head><meta charset='utf-8'>
    <title>{APP_NAME} {APP_VERSION}</title></head>
    <body>
    <h1>{APP_NAME} {APP_VERSION}</h1>
    <p>Backend operacional em modo DRY-RUN.</p>
    <p>Trading real permanentemente bloqueado.</p>
    <p>Abra /app52 para o painel.</p>
    </body></html>"""


@app.get("/api/health")
def health():
    wallet = wallet_row()

    return {
        "status": "online",
        "app": APP_NAME,
        "version": APP_VERSION,
        "database": (
            "connected" if wallet
            else "connected_wallet_missing"
        ),
        "mode": "DRY_RUN",
        "private_api_used": False,
        "live_trading_enabled": False,
        "orders_enabled": False,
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
        "mode": "DRY_RUN",
        "private_api_used": False,
        "live_trading_enabled": False,
        "live_armed": False,
        "emergency_stop": True,
        "live_max_order_usd": 0,
        "orders_enabled": False,
        "last_scan": last_scan,
        "app_token_configured": bool(APP_TOKEN),
        "adaptive_engine_version": ENGINE_VERSION
    }


@app.get("/api/markets")
def markets():
    if last_scan_result:
        return last_scan_result

    output = []

    for asset in ASSETS:
        try:
            output.append(analyze_market(asset))
        except Exception as exc:
            output.append({
                "asset": asset,
                "symbol": symbol_for(asset),
                "signal": "ERRO",
                "error": str(exc),
                "time": now_iso()
            })

    return output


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
            fee = gross * FEE_PERCENT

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


# Rotas de conta privada desativadas.
# Nenhuma consulta de saldo ou carteira e permitida.

@app.get("/api/account")
def account(
    x_app_token: Optional[str] = Header(default=None)
):
    require_token(x_app_token)

    raise HTTPException(
        403,
        "Acesso a conta privada Kraken desativado. "
        "Este sistema utiliza somente dados publicos."
    )


@app.get("/api/live/preflight")
def live_preflight(
    x_app_token: Optional[str] = Header(default=None)
):
    require_token(x_app_token)

    raise HTTPException(
        403,
        "Preflight real desativado. Trading real permanentemente bloqueado."
    )


@app.get("/api/live/status")
def live_status(
    x_app_token: Optional[str] = Header(default=None)
):
    require_token(x_app_token)

    return {
        "environment_enabled": False,
        "armed": False,
        "emergency_stop": True,
        "max_order_usd": 0,
        "orders_enabled": False,
        "private_api_used": False,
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
        "Trading real permanentemente bloqueado na versao 5.9.0."
    )


@app.post("/api/live/disarm")
def live_disarm(
    x_app_token: Optional[str] = Header(default=None)
):
    require_token(x_app_token)

    set_live_control(False, True)

    return {
        "status": "disarmed",
        "armed": False,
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
        "Ordens reais bloqueadas permanentemente. "
        "Utilize exclusivamente o DRY-RUN."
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
            "attachment; filename=autotrader-v5-9-0-backup.json"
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

        # Remove candle aberto para manter consistencia historica.
        if len(candles) > 1:
            candles = candles[:-1]

        return {
            "asset": asset,
            "symbol": symbol_for(asset),
            "timeframe": timeframe,
            "count": len(candles),
            "candles": [{
                "time": int(c[0] / 1000),
                "timestamp": int(c[0]),
                "open": float(c[1]),
                "high": float(c[2]),
                "low": float(c[3]),
                "close": float(c[4]),
                "volume": float(c[5])
            } for c in candles],
            "source": "Kraken Public API",
            "time": now_iso()
        }

    except Exception as exc:
        logger.exception(
            "Erro candles %s",
            asset
        )

        raise HTTPException(
            502,
            f"Falha ao consultar candles publicos da Kraken: {exc}"
        )


@app.get("/api/adaptive/status")
def adaptive_status():
    output = []

    for asset in ASSETS:
        try:
            # PADRONIZAÇÃO: diagnóstico usa a mesma constante de 500.
            candles = fetch_closed_candles(
                asset,
                limit=ANALYSIS_CANDLE_LIMIT
            )

            config = EngineConfig(
                fee_rate=FEE_PERCENT
            )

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

            selected_strategy = (
                report.get("best_strategy")
                if isinstance(report, dict)
                else None
            )

            eligible = (
                bool(report.get("approved"))
                if isinstance(report, dict)
                else False
            )

            db_execute("""
                INSERT INTO adaptive_strategy_runs(
                    asset,regime,selected_strategy,eligible,report
                )
                VALUES(%s,%s,%s,%s,%s::jsonb)
            """, (
                asset,
                (
                    regime.get("regime")
                    if isinstance(regime, dict)
                    else str(regime)
                ),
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
        "app_version": APP_VERSION,
        "results": output,
        "warning": (
            "Backtest historico nao garante resultados futuros. "
            "A aprovacao historica nao garante execucao. "
            "Este modulo nao envia ordens reais."
        )
    }


@app.get("/api/adaptive/history")
def adaptive_history():
    return db_execute(
        """
        SELECT *
        FROM adaptive_strategy_runs
        ORDER BY id DESC
        LIMIT 40
        """,
        fetch="all"
    )
