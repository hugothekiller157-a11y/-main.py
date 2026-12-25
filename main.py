import os
import json
import asyncio
import logging
import urllib.request
from datetime import datetime, timezone, timedelta
from contextlib import asynccontextmanager
from typing import Optional

import ccxt
from psycopg_pool import ConnectionPool
from psycopg.rows import dict_row
from fastapi import FastAPI, Header, HTTPException
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.encoders import jsonable_encoder
from pydantic import BaseModel, Field

# =========================================================
# AUTOTRADER IA V5.2.0 - KRAKEN SPOT / USD
# Simulacao e ledger real separados.
# Historico simulado reconciliado por custo FIFO.
# Monitor com controle de concorrencia e parada segura.
# Ordens reais bloqueadas por padrao.
# =========================================================

APP_NAME = "AutoTrader IA"
APP_VERSION = "5.2.0"
QUOTE = "USD"
ASSETS = ["BTC", "ETH", "ADA", "SOL"]
TIMEFRAME = os.getenv("TIMEFRAME", "15m")
INITIAL_CAPITAL_BRL = float(os.getenv("INITIAL_CAPITAL_BRL", "100"))
FEE_PERCENT = float(os.getenv("FEE_PERCENT", "0.0026"))
LIVE_FEE_ESTIMATE = float(os.getenv("LIVE_FEE_ESTIMATE", str(FEE_PERCENT)))
LIVE_MAX_ORDER_USD = min(2.0, max(0.0, float(os.getenv("LIVE_MAX_ORDER_USD", "2"))))
LIVE_TRADING_ENABLED = os.getenv("LIVE_TRADING_ENABLED", "false").lower() == "true"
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


def symbol_for(asset):
    return f"{asset}/{QUOTE}"


def get_connection():
    if pool is None:
        raise RuntimeError("Banco Neon nao inicializado.")
    return pool.connection()


def db_execute(query, params=None, fetch=None):
    with get_connection() as conn:
        with conn.cursor(row_factory=dict_row) as cur:
            cur.execute(query, params or ())
            if fetch == "one":
                return cur.fetchone()
            if fetch == "all":
                return cur.fetchall()
            return cur.rowcount


def db_transaction(callback):
    with get_connection() as conn:
        with conn.transaction():
            with conn.cursor(row_factory=dict_row) as cur:
                return callback(cur)


def require_token(token):
    if not APP_TOKEN:
        raise HTTPException(
            status_code=503,
            detail="APP_TOKEN nao configurado no Render. Configure-o nas variaveis de ambiente."
        )
    if not token or token != APP_TOKEN:
        raise HTTPException(
            status_code=401,
            detail="APP_TOKEN ausente ou invalido."
        )


def private_client():
    global private_exchange

    if not KRAKEN_API_KEY or not KRAKEN_API_SECRET:
        raise HTTPException(
            status_code=503,
            detail="Credenciais Kraken nao configuradas."
        )

    if private_exchange is None:
        private_exchange = ccxt.kraken({
            "apiKey": KRAKEN_API_KEY,
            "secret": KRAKEN_API_SECRET,
            "enableRateLimit": True,
            "timeout": 25000,
            "options": {"adjustForTimeDifference": True}
        })

    return private_exchange


def get_usd_brl():
    configured = os.getenv("USD_BRL_RATE", "").strip()

    if configured and as_float(configured) > 0:
        return as_float(configured)

    urls = [
        "https://open.er-api.com/v6/latest/USD",
        "https://api.frankfurter.app/latest?from=USD&to=BRL"
    ]

    for url in urls:
        try:
            req = urllib.request.Request(
                url,
                headers={"User-Agent": "AutoTraderIA/5.2.0"}
            )

            with urllib.request.urlopen(req, timeout=10) as response:
                data = json.loads(response.read().decode("utf-8"))

            rate = as_float(data.get("rates", {}).get("BRL"))

            if rate > 0:
                return rate

        except Exception as exc:
            logger.warning("Falha cotacao USD/BRL: %s", exc)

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
    """
    Recalcula vendas simuladas pelo custo FIFO.
    Preserva pnl antigo em legacy_pnl e audita cada venda uma unica vez.
    Nao altera carteira, posicoes abertas ou ledger real.
    """

    def op(cur):
        cur.execute("""
            SELECT id, asset, side, price, quantity, fee, pnl,
                   gross_usd, fee_usd, net_usd, created_at
            FROM trades
            WHERE UPPER(side) IN ('COMPRA', 'VENDA')
            ORDER BY created_at ASC, id ASC
            FOR UPDATE
        """)

        trades = cur.fetchall()

        cur.execute(
            "SELECT trade_id FROM simulation_pnl_reconciliation"
        )

        already_reconciled = {
            int(row["trade_id"]) for row in cur.fetchall()
        }

        inventory = {}
        blocked_assets = set()
        corrected = 0

        for trade in trades:
            trade_id = int(trade["id"])
            asset = str(trade["asset"] or "").upper()
            side = str(trade["side"]).upper()
            qty = as_float(trade["quantity"])

            if not asset or qty <= 0:
                continue

            gross = as_float(trade["gross_usd"])
            fee = as_float(
                trade["fee_usd"]
                if trade["fee_usd"] is not None
                else trade["fee"]
            )
            price_value = as_float(trade["price"])

            if gross <= 0:
                gross = price_value * qty

            if side == "COMPRA":
                buy_cost = as_float(trade["net_usd"])

                if buy_cost <= 0:
                    buy_cost = gross + fee

                inventory.setdefault(asset, []).append({
                    "quantity": qty,
                    "cost": buy_cost
                })
                continue

            if asset in blocked_assets:
                continue

            sale_net = as_float(trade["net_usd"])

            if sale_net <= 0:
                sale_net = gross - fee

            lots = inventory.setdefault(asset, [])
            remaining = qty
            allocated_cost = 0.0
            allocations = []

            for lot in lots:
                if remaining <= max(1e-12, qty * 1e-10):
                    break

                available = lot["quantity"]

                if available <= 0:
                    continue

                used = min(remaining, available)
                cost_part = lot["cost"] * (used / available)

                allocations.append((lot, used, cost_part))
                allocated_cost += cost_part
                remaining -= used

            tolerance = max(1e-10, qty * 1e-8)

            if remaining > tolerance:
                blocked_assets.add(asset)

                logger.warning(
                    "FIFO nao reconciliado para venda %s (%s): faltam %.12f unidades.",
                    trade_id,
                    asset,
                    remaining
                )
                continue

            new_pnl = sale_net - allocated_cost

            for lot, used, cost_part in allocations:
                lot["quantity"] = max(
                    0.0,
                    lot["quantity"] - used
                )
                lot["cost"] = max(
                    0.0,
                    lot["cost"] - cost_part
                )

            if trade_id in already_reconciled:
                continue

            reconciled_at = now_iso()
            old_pnl = as_float(trade["pnl"])

            cur.execute("""
                UPDATE trades
                SET legacy_pnl = COALESCE(legacy_pnl, pnl),
                    pnl = %s,
                    pnl_reconciled_at = %s
                WHERE id = %s
            """, (
                new_pnl,
                reconciled_at,
                trade_id
            ))

            cur.execute("""
                INSERT INTO simulation_pnl_reconciliation
                    (trade_id, old_pnl, corrected_pnl, allocated_cost_usd,
                     sale_net_usd, reconciled_at)
                VALUES (%s, %s, %s, %s, %s, %s)
                ON CONFLICT (trade_id) DO NOTHING
            """, (
                trade_id,
                old_pnl,
                new_pnl,
                allocated_cost,
                sale_net,
                reconciled_at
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
        kwargs={"row_factory": dict_row},
        open=True
    )

    # Apenas criacao/adicao de estruturas.
    # Nenhuma tabela ou linha e apagada.

    db_execute("""
        CREATE TABLE IF NOT EXISTS wallet (
            id INTEGER PRIMARY KEY,
            currency TEXT DEFAULT 'USD',
            initial_capital_brl NUMERIC,
            usd_brl_rate_at_start NUMERIC,
            initial_capital_usd NUMERIC,
            cash_usd NUMERIC,
            created_at TIMESTAMPTZ DEFAULT NOW()
        )
    """)

    db_execute("""
        CREATE TABLE IF NOT EXISTS positions (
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
        )
    """)

    db_execute(
        "ALTER TABLE positions ADD COLUMN IF NOT EXISTS id BIGSERIAL"
    )
    db_execute(
        "ALTER TABLE positions ADD COLUMN IF NOT EXISTS cost_usd DOUBLE PRECISION"
    )

    db_execute("""
        CREATE TABLE IF NOT EXISTS trades (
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
        )
    """)

    for col, typ in [
        ("symbol", "TEXT"),
        ("gross_usd", "DOUBLE PRECISION"),
        ("fee_usd", "DOUBLE PRECISION"),
        ("net_usd", "DOUBLE PRECISION"),
        ("legacy_pnl", "DOUBLE PRECISION"),
        ("pnl_reconciled_at", "TEXT")
    ]:
        db_execute(
            f"ALTER TABLE trades ADD COLUMN IF NOT EXISTS {col} {typ}"
        )

    db_execute("""
        CREATE TABLE IF NOT EXISTS simulation_pnl_reconciliation (
            trade_id BIGINT PRIMARY KEY,
            old_pnl DOUBLE PRECISION,
            corrected_pnl DOUBLE PRECISION NOT NULL,
            allocated_cost_usd DOUBLE PRECISION NOT NULL,
            sale_net_usd DOUBLE PRECISION NOT NULL,
            reconciled_at TEXT NOT NULL
        )
    """)

    db_execute("""
        CREATE TABLE IF NOT EXISTS cooldowns (
            asset TEXT NOT NULL,
            symbol TEXT,
            until_at TEXT NOT NULL,
            reason TEXT NOT NULL
        )
    """)

    db_execute(
        "ALTER TABLE cooldowns ADD COLUMN IF NOT EXISTS symbol TEXT"
    )

    db_execute(
        "UPDATE positions SET cost_usd=invested WHERE cost_usd IS NULL"
    )

    db_execute("""
        UPDATE positions
        SET symbol=asset || '/USD'
        WHERE symbol IS NULL AND asset IS NOT NULL
    """)

    db_execute("""
        UPDATE trades
        SET symbol=asset || '/USD'
        WHERE symbol IS NULL AND asset IS NOT NULL
    """)

    db_execute(
        "UPDATE trades SET gross_usd=price*quantity WHERE gross_usd IS NULL"
    )

    db_execute(
        "UPDATE trades SET fee_usd=fee WHERE fee_usd IS NULL"
    )

    db_execute("""
        UPDATE trades
        SET net_usd = CASE
            WHEN UPPER(side) = 'COMPRA' THEN gross_usd + fee_usd
            ELSE gross_usd - fee_usd
        END
        WHERE net_usd IS NULL
    """)

    db_execute("""
        UPDATE cooldowns
        SET symbol=asset || '/USD'
        WHERE symbol IS NULL AND asset IS NOT NULL
    """)

    # Ledger exclusivo de operacoes reais, preservado separadamente.

    db_execute("""
        CREATE TABLE IF NOT EXISTS live_positions (
            asset TEXT PRIMARY KEY,
            symbol TEXT NOT NULL,
            quantity DOUBLE PRECISION NOT NULL,
            entry_price DOUBLE PRECISION NOT NULL,
            cost_usd DOUBLE PRECISION NOT NULL,
            stop_price DOUBLE PRECISION NOT NULL,
            take_price DOUBLE PRECISION NOT NULL,
            opened_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        )
    """)

    db_execute("""
        CREATE TABLE IF NOT EXISTS live_orders (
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
        )
    """)

    db_execute("""
        CREATE TABLE IF NOT EXISTS live_trades (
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
        )
    """)

    db_execute("""
        CREATE TABLE IF NOT EXISTS live_control (
            id INTEGER PRIMARY KEY CHECK(id=1),
            armed BOOLEAN NOT NULL DEFAULT FALSE,
            emergency_stop BOOLEAN NOT NULL DEFAULT TRUE,
            updated_at TEXT NOT NULL
        )
    """)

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
        "Neon conectado. Dados existentes preservados; ledger real separado."
    )


def calculate_ema(values, period):
    if len(values) < period:
        return None

    multiplier = 2 / (period + 1)
    ema = sum(values[:period]) / period

    for value in values[period:]:
        ema = value * multiplier + ema * (1 - multiplier)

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

    avg_gain = sum(gains[:period]) / period
    avg_loss = sum(losses[:period]) / period

    for i in range(period, len(gains)):
        avg_gain = (
            avg_gain * (period - 1) + gains[i]
        ) / period

        avg_loss = (
            avg_loss * (period - 1) + losses[i]
        ) / period

    if avg_loss == 0:
        return 100.0

    rs = avg_gain / avg_loss

    return 100 - 100 / (1 + rs)


def analyze_market(asset):
    symbol = symbol_for(asset)

    candles = public_exchange.fetch_ohlcv(
        symbol,
        timeframe=TIMEFRAME,
        limit=230
    )

    if len(candles) > 1:
        candles = candles[:-1]

    if len(candles) < 201:
        raise RuntimeError(
            "Historico insuficiente para indicadores."
        )

    closes = [as_float(c[4]) for c in candles]
    price = closes[-1]

    ema9 = calculate_ema(closes, 9)
    ema21 = calculate_ema(closes, 21)
    ema200 = calculate_ema(closes, 200)
    rsi = calculate_rsi(closes, 14)

    signal = "NEUTRO"

    if all(x is not None for x in [ema9, ema21, ema200, rsi]):
        if ema9 > ema21 and price > ema200 and 40 <= rsi <= 68:
            signal = "COMPRA"
        elif ema9 < ema21 or price < ema200 or rsi >= 75:
            signal = "VENDA"

    return {
        "asset": asset,
        "symbol": symbol,
        "price": price,
        "ema9": ema9,
        "ema21": ema21,
        "ema200": ema200,
        "rsi": rsi,
        "signal": signal,
        "time": now_iso()
    }


def cooldown_active(asset):
    row = db_execute(
        """
        SELECT until_at FROM cooldowns
        WHERE asset=%s OR symbol=%s LIMIT 1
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
                asset,symbol,quantity,entry_price,stop_price,
                take_price,invested,cost_usd,opened_at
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
            VALUES(
                %s,%s,'COMPRA',%s,%s,%s,0,%s,%s,%s,
                'SINAL_COMPRA',%s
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
    fee = qty * price * FEE_PERCENT
    net = gross - fee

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
    signal = result["signal"]

    pos = get_sim_position(asset)

    if pos:
        entry = as_float(pos["entry_price"])
        change = (price - entry) / entry if entry else 0

        if change <= -STOP_LOSS_PERCENT:
            return simulate_sell(asset, price, "STOP LOSS")

        if change >= TAKE_PROFIT_PERCENT:
            return simulate_sell(asset, price, "TAKE PROFIT")

        if signal == "VENDA":
            return simulate_sell(asset, price, "SINAL_VENDA")

        return {
            "status": "holding",
            "symbol": symbol_for(asset),
            "change_percent": change * 100
        }

    if signal == "COMPRA":
        return simulate_buy(asset, price)

    return {
        "status": "waiting",
        "signal": signal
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
    """
    Executa somente um ciclo por vez.
    Evita concorrencia entre monitor automatico e chamada manual.
    """

    async with simulation_scan_lock:
        started = now_utc()

        logger.info(
            "Ciclo de simulacao iniciado. origem=%s",
            source
        )

        try:
            results = await asyncio.to_thread(
                scan_simulation
            )

            errors = sum(
                1 for item in results
                if item.get("signal") == "ERRO"
            )

            logger.info(
                "Ciclo de simulacao concluido. origem=%s ativos=%s erros=%s last_scan=%s",
                source,
                len(results),
                errors,
                last_scan
            )

            return results

        except Exception:
            logger.exception(
                "Falha no ciclo de simulacao. origem=%s duracao_s=%.2f",
                source,
                (now_utc() - started).total_seconds()
            )
            raise


async def simulation_monitor():
    global monitor_running

    logger.info(
        "Monitor de simulacao iniciado. intervalo=%ss",
        SCAN_INTERVAL_SECONDS
    )

    try:
        while not monitor_stop_event.is_set():
            try:
                await run_simulation_scan(
                    source="automatico"
                )

            except Exception:
                logger.exception(
                    "Erro no monitor automatico; nova tentativa no proximo ciclo."
                )

            if monitor_stop_event.is_set():
                break

            try:
                await asyncio.wait_for(
                    monitor_stop_event.wait(),
                    timeout=SCAN_INTERVAL_SECONDS
                )

            except asyncio.TimeoutError:
                pass

    except asyncio.CancelledError:
        logger.info("Monitor de simulacao cancelado.")
        raise

    finally:
        monitor_running = False
        logger.info("Monitor de simulacao finalizado.")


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
        SET armed=%s, emergency_stop=%s, updated_at=%s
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
            status_code=403,
            detail="LIVE_TRADING_ENABLED=false no Render; ordens reais bloqueadas."
        )

    if not ctl["armed"] or ctl["emergency_stop"]:
        raise HTTPException(
            status_code=403,
            detail="Modulo real desarmado ou parada de emergencia ativa."
        )

    if LIVE_MAX_ORDER_USD <= 0:
        raise HTTPException(
            status_code=403,
            detail="LIVE_MAX_ORDER_USD invalido."
        )


def free_balance(balance, currency):
    return as_float(
        (balance.get("free") or {}).get(currency)
    )


def persist_live_order(order, asset, side, requested_usd, reason):
    oid = str(order.get("id") or "")

    if not oid:
        raise RuntimeError(
            "Kraken nao retornou identificador da ordem; confira a conta antes de reenviar."
        )

    raw = json.dumps(order, default=str)
    fee = as_float(
        (order.get("fee") or {}).get("cost")
    )

    db_execute("""
        INSERT INTO live_orders(
            exchange_order_id,asset,symbol,side,order_type,status,
            requested_usd,requested_quantity,filled_quantity,
            average_price,cost_usd,fee_usd,reason,raw_json,
            created_at,updated_at
        )
        VALUES(
            %s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,
            %s::jsonb,%s,%s
        )
        ON CONFLICT(exchange_order_id) DO UPDATE SET
            status=EXCLUDED.status,
            filled_quantity=EXCLUDED.filled_quantity,
            average_price=EXCLUDED.average_price,
            cost_usd=EXCLUDED.cost_usd,
            fee_usd=EXCLUDED.fee_usd,
            raw_json=EXCLUDED.raw_json,
            updated_at=EXCLUDED.updated_at
    """, (
        oid,
        asset,
        symbol_for(asset),
        side,
        "limit_ioc",
        str(order.get("status") or "unknown"),
        requested_usd,
        as_float(order.get("amount")),
        as_float(order.get("filled")),
        as_float(order.get("average")),
        as_float(order.get("cost")),
        fee,
        reason,
        raw,
        now_iso(),
        now_iso()
    ))

    return oid


def execute_live_order(
    asset,
    side,
    amount_usd=None,
    reason="MANUAL"
):
    ensure_live_armed()

    ex = private_client()
    symbol = symbol_for(asset)

    ex.load_markets()

    market = ex.market(symbol)
    ticker = ex.fetch_ticker(symbol)

    reference = as_float(
        ticker.get("ask" if side == "buy" else "bid")
        or ticker.get("last")
    )

    if reference <= 0:
        raise HTTPException(
            status_code=502,
            detail="Cotacao invalida na Kraken."
        )

    balance = ex.fetch_balance()

    if side == "buy":
        budget = min(
            as_float(amount_usd),
            LIVE_MAX_ORDER_USD
        )

        if budget <= 0:
            raise HTTPException(
                status_code=400,
                detail="Valor de compra invalido."
            )

        if free_balance(balance, QUOTE) < budget:
            raise HTTPException(
                status_code=400,
                detail="Saldo USD livre insuficiente."
            )

        qty = float(
            ex.amount_to_precision(
                symbol,
                budget / (
                    reference * (
                        1 + max(0, LIVE_FEE_ESTIMATE)
                    )
                )
            )
        )

        price = float(
            ex.price_to_precision(symbol, reference)
        )

        est_cost = qty * price

        min_cost = as_float(
            (market.get("limits") or {})
            .get("cost", {})
            .get("min")
        )

        if qty <= 0 or est_cost <= 0:
            raise HTTPException(
                status_code=400,
                detail="Quantidade abaixo da precisao minima."
            )

        if min_cost and est_cost < min_cost:
            raise HTTPException(
                status_code=400,
                detail=f"Ordem abaixo do minimo da Kraken: {min_cost} USD."
            )

        if (
            est_cost * (1 + max(0, LIVE_FEE_ESTIMATE))
            > budget + 1e-8
        ):
            raise HTTPException(
                status_code=400,
                detail="A quantidade calculada ultrapassa US$ 2 incluindo taxa estimada."
            )

        if (
            est_cost * (1 + max(0, LIVE_FEE_ESTIMATE))
            > free_balance(balance, QUOTE)
        ):
            raise HTTPException(
                status_code=400,
                detail="Saldo livre insuficiente incluindo taxa estimada."
            )

    else:
        pos = get_live_position(asset)

        if not pos or as_float(pos["quantity"]) <= 0:
            raise HTTPException(
                status_code=400,
                detail="Nao ha posicao real registrada para vender."
            )

        qty = float(
            ex.amount_to_precision(
                symbol,
                as_float(pos["quantity"])
            )
        )

        price = float(
            ex.price_to_precision(symbol, reference)
        )

        if free_balance(balance, asset) + 1e-12 < qty:
            raise HTTPException(
                status_code=400,
                detail=f"Saldo livre {asset} insuficiente."
            )

        budget = None

    try:
        order = ex.create_order(
            symbol,
            "limit",
            side,
            qty,
            price,
            {"timeInForce": "IOC"}
        )

        if order.get("id"):
            try:
                order = ex.fetch_order(
                    order["id"],
                    symbol
                )

            except Exception as fetch_exc:
                logger.warning(
                    "Nao foi possivel atualizar ordem %s: %s",
                    order["id"],
                    fetch_exc
                )

        persist_live_order(
            order,
            asset,
            side,
            budget,
            reason
        )

    except HTTPException:
        raise

    except Exception as exc:
        logger.exception(
            "Erro ao enviar ordem para Kraken"
        )

        raise HTTPException(
            status_code=502,
            detail=f"Falha ao enviar/confirmar ordem. Confira a Kraken antes de reenviar: {exc}"
        )

    filled = as_float(order.get("filled"))
    average = as_float(order.get("average")) or price
    cost = as_float(order.get("cost")) or filled * average
    fee = as_float(
        (order.get("fee") or {}).get("cost")
    )

    if filled > 0:
        if side == "buy":
            old = get_live_position(asset)

            old_qty = (
                as_float(old["quantity"]) if old else 0
            )
            old_cost = (
                as_float(old["cost_usd"]) if old else 0
            )

            new_qty = old_qty + filled
            new_cost = old_cost + cost + fee
            avg = new_cost / new_qty if new_qty else average

            db_execute("""
                INSERT INTO live_positions(
                    asset,symbol,quantity,entry_price,cost_usd,
                    stop_price,take_price,opened_at,updated_at
                )
                VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s)
                ON CONFLICT(asset) DO UPDATE SET
                    quantity=EXCLUDED.quantity,
                    entry_price=EXCLUDED.entry_price,
                    cost_usd=EXCLUDED.cost_usd,
                    stop_price=EXCLUDED.stop_price,
                    take_price=EXCLUDED.take_price,
                    updated_at=EXCLUDED.updated_at
            """, (
                asset,
                symbol,
                new_qty,
                avg,
                new_cost,
                avg * (1 - STOP_LOSS_PERCENT),
                avg * (1 + TAKE_PROFIT_PERCENT),
                old["opened_at"] if old else now_iso(),
                now_iso()
            ))

            realized = None
            gross = cost
            net = cost + fee

        else:
            old = get_live_position(asset)

            old_qty = (
                as_float(old["quantity"]) if old else 0
            )
            old_cost = (
                as_float(old["cost_usd"]) if old else 0
            )

            sold = min(filled, old_qty)
            allocated = (
                old_cost * (sold / old_qty)
                if old_qty else 0
            )

            gross = cost
            net = cost - fee
            realized = net - allocated
            remaining = max(0, old_qty - sold)

            if remaining <= 1e-12:
                db_execute(
                    "DELETE FROM live_positions WHERE asset=%s",
                    (asset,)
                )

            else:
                db_execute("""
                    UPDATE live_positions
                    SET quantity=%s,cost_usd=%s,updated_at=%s
                    WHERE asset=%s
                """, (
                    remaining,
                    old_cost - allocated,
                    now_iso(),
                    asset
                ))

        db_execute("""
            INSERT INTO live_trades(
                exchange_order_id,asset,symbol,side,quantity,price,
                gross_usd,fee_usd,net_usd,realized_pnl_usd,
                reason,created_at
            )
            VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
        """, (
            str(order.get("id") or ""),
            asset,
            symbol,
            side,
            filled,
            average,
            gross,
            fee,
            net,
            realized,
            reason,
            now_iso()
        ))

    return {
        "status": "order_processed",
        "symbol": symbol,
        "side": side,
        "order_id": order.get("id"),
        "exchange_status": order.get("status"),
        "requested_quantity": qty,
        "filled_quantity": filled,
        "average_price": average,
        "cost_usd": cost,
        "fee_usd": fee,
        "message": (
            "Somente quantidade efetivamente preenchida foi contabilizada. "
            "Confira a ordem na Kraken."
        )
    }


@asynccontextmanager
async def lifespan(app):
    global monitor_running

    initialize_database()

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


class LiveOrderRequest(BaseModel):
    asset: str
    side: str
    amount_usd: Optional[float] = Field(
        default=2,
        gt=0,
        le=2
    )


HTML_PAGE = r"""<!doctype html>
<html lang="pt-BR">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<meta name="theme-color" content="#08111f">
<title>AutoTrader IA V5.2.0</title>
<style>
:root{color-scheme:dark;--bg:#08111f;--panel:#111e30;--line:#24364d;--muted:#91a4bd;--cyan:#38bdf8;--green:#34d399;--red:#fb7185}
*{box-sizing:border-box}
body{margin:0;background:linear-gradient(160deg,#0b1a2d,#08111f 55%);color:#e5edf7;font:15px Arial,sans-serif}
main{max-width:1050px;margin:auto;padding:18px}
.top{display:flex;align-items:center;justify-content:space-between;gap:12px;flex-wrap:wrap}
h1{font-size:25px;margin:5px 0;color:var(--cyan)}
h2{font-size:17px;margin:0 0 14px}
.muted,small{color:var(--muted)}
.pill{display:inline-block;padding:7px 11px;border:1px solid var(--line);border-radius:30px;font-size:12px}
.grid{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:12px;margin:16px 0}
.card{background:rgba(17,30,48,.96);border:1px solid var(--line);border-radius:15px;padding:16px;margin:12px 0;box-shadow:0 8px 28px #0002}
.kpi{font-size:22px;font-weight:700;color:var(--cyan);overflow-wrap:anywhere}
.label{font-size:12px;color:var(--muted);margin-bottom:8px}
button{border:0;border-radius:9px;padding:12px 14px;margin:5px 4px 5px 0;font-weight:700;color:white;background:#2563eb;cursor:pointer}
button.start{background:#15803d}
button.stop{background:#b91c1c}
button:disabled{opacity:.45;cursor:not-allowed}
input{width:100%;padding:12px;border-radius:9px;border:1px solid var(--line);background:#081525;color:white;margin:7px 0}
.row{display:flex;gap:8px;align-items:center;flex-wrap:wrap}
.row input{flex:1;min-width:160px}
.tablewrap{overflow-x:auto}
table{width:100%;border-collapse:collapse;min-width:520px}
td,th{text-align:left;padding:10px 8px;border-bottom:1px solid var(--line);font-size:13px}
th{color:var(--muted)}
.good{color:var(--green)}
.bad{color:var(--red)}
.neutral{color:#fbbf24}
.notice{padding:11px;background:#0a192b;border:1px solid var(--line);border-radius:10px;color:var(--muted);font-size:13px}
#message{min-height:20px;color:#fbbf24;font-size:13px}
@media(max-width:650px){
main{padding:12px}
.grid{grid-template-columns:repeat(2,minmax(0,1fr));gap:8px}
.card{padding:13px}
.kpi{font-size:19px}
h1{font-size:22px}
}
</style>
</head>
<body>
<main>

<div class="top">
<div>
<h1>AutoTrader IA</h1>
<div class="muted">Kraken Spot · USD · V5.2.0</div>
</div>
<span class="pill" id="connection">Conectando...</span>
</div>

<section class="card">
<h2>Protecao do painel</h2>
<div class="notice">
Informe o APP_TOKEN configurado no Render para liberar os comandos.
O token fica somente nesta sessao do navegador e nao esta gravado no aplicativo.
</div>
<div class="row">
<input id="token" type="password" placeholder="Cole seu APP_TOKEN aqui" autocomplete="off">
<button onclick="saveToken()">VALIDAR TOKEN</button>
<button onclick="clearToken()">LIMPAR</button>
</div>
<div id="message"></div>
</section>

<section class="card">
<h2>Monitor da simulacao</h2>
<div id="status" class="muted">Carregando...</div>
<button class="start" id="startBtn" onclick="act('/api/start')">INICIAR SIMULACAO</button>
<button class="stop" id="stopBtn" onclick="act('/api/stop')">PARAR SIMULACAO</button>
<button onclick="act('/api/scan')">ANALISAR AGORA</button>
<p class="muted">
Analise automatica a cada 60 segundos. Nenhuma ordem real e enviada pela simulacao.
</p>
</section>

<div class="grid">
<div class="card">
<div class="label">Saldo disponivel</div>
<div class="kpi" id="cash">--</div>
</div>
<div class="card">
<div class="label">Patrimonio estimado</div>
<div class="kpi" id="equity">--</div>
</div>
<div class="card">
<div class="label">Resultado simulado</div>
<div class="kpi" id="profit">--</div>
<small id="profitPct">--</small>
</div>
</div>

<section class="card">
<h2>Mercados monitorados</h2>
<div class="tablewrap">
<table>
<thead>
<tr><th>Par</th><th>Preco USD</th><th>Sinal</th><th>RSI</th></tr>
</thead>
<tbody id="markets">
<tr><td colspan="4">Carregando...</td></tr>
</tbody>
</table>
</div>
</section>

<section class="card">
<h2>Posicoes simuladas</h2>
<div class="tablewrap">
<table>
<thead>
<tr><th>Ativo</th><th>Quantidade</th><th>Custo</th><th>Preco atual</th></tr>
</thead>
<tbody id="positions">
<tr><td colspan="4">Carregando...</td></tr>
</tbody>
</table>
</div>
</section>

<section class="card">
<h2>Historico de operacoes simuladas</h2>
<div class="tablewrap">
<table>
<thead>
<tr>
<th>Data</th><th>Par</th><th>Lado</th>
<th>Valor liquido/custo</th><th>PnL realizado</th><th>Motivo</th>
</tr>
</thead>
<tbody id="history">
<tr><td colspan="6">Carregando...</td></tr>
</tbody>
</table>
</div>
</section>

<section class="card">
<h2>Modulo real protegido</h2>
<p class="notice">
Operacoes reais permanecem desativadas por padrao.
Limite tecnico maximo de compra: US$ 2 por ordem.
O sistema nao usa permissao de saque.
Nao ative LIVE_TRADING_ENABLED durante os testes.
</p>
<small>Carteira simulada e ledger real separados · V5.2.0</small>
</section>

</main>

<script>
const $=id=>document.getElementById(id);

function token(){
 return sessionStorage.getItem('autotrader_token')||'';
}

function money(v){
 return v==null?'--':Number(v).toFixed(4)+' USD';
}

async function api(path,method='GET'){
 const headers={};

 if(token()){
  headers['X-App-Token']=token();
 }

 const r=await fetch(path,{method,headers});
 let d={};

 try{
  d=await r.json();
 }catch(e){}

 if(!r.ok){
  throw Error(d.detail||('Erro HTTP '+r.status));
 }

 return d;
}

function saveToken(){
 const t=$('token').value.trim();

 if(!t){
  $('message').textContent='Informe o token.';
  return;
 }

 sessionStorage.setItem('autotrader_token',t);
 validateToken();
}

function clearToken(){
 sessionStorage.removeItem('autotrader_token');
 $('token').value='';
 $('message').textContent='Token removido desta sessao.';
 setButtons(false);
}

async function validateToken(){
 try{
  await api('/api/live/status');
  $('message').textContent='Token validado. Comandos liberados.';
  $('message').className='good';
  setButtons(true);
 }catch(e){
  $('message').textContent=e.message;
  $('message').className='bad';
  setButtons(false);
 }
}

function setButtons(ok){
 $('startBtn').disabled=!ok;
 $('stopBtn').disabled=!ok;
}

async function act(path){
 try{
  $('message').textContent='Executando...';
  const d=await api(path,'POST');
  $('message').textContent=d.status||'Comando concluido';
  await refresh();
 }catch(e){
  $('message').textContent=e.message;
  $('message').className='bad';
 }
}

function signalClass(s){
 return s==='COMPRA'?'good':
        s==='VENDA'?'bad':
        s==='ERRO'?'bad':'neutral';
}

async function refresh(){
 try{
  const [s,w,m,h]=await Promise.all([
   api('/api/status'),
   api('/api/simulation'),
   api('/api/markets'),
   api('/api/history')
  ]);

  $('connection').textContent='SERVICO ONLINE';
  $('connection').className='pill good';

  $('status').innerHTML=s.simulation_running
   ?'<span class="good">● SIMULACAO ATIVA</span>'
   :'<span class="bad">● SIMULACAO PARADA</span>';

  $('cash').textContent=money(w.cash_usd);
  $('equity').textContent=money(w.equity_usd);
  $('profit').textContent=money(w.profit_usd);

  $('profit').className='kpi '+
   (Number(w.profit_usd)>=0?'good':'bad');

  $('profitPct').textContent=
   w.profit_percent==null
    ?'Avaliacao incompleta'
    :Number(w.profit_percent).toFixed(2)+'% desde o inicio';

  $('markets').innerHTML=(m||[]).map(x=>`
   <tr>
    <td>${x.symbol}</td>
    <td>${x.price==null?(x.error||'--'):Number(x.price).toFixed(6)}</td>
    <td class="${signalClass(x.signal)}">${x.signal}</td>
    <td>${x.rsi==null?'--':Number(x.rsi).toFixed(1)}</td>
   </tr>
  `).join('')||'<tr><td colspan="4">Sem dados</td></tr>';

  $('positions').innerHTML=(w.positions||[]).map(p=>`
   <tr>
    <td>${p.symbol}</td>
    <td>${Number(p.quantity).toFixed(8)}</td>
    <td>${money(p.cost_usd)}</td>
    <td>${p.current_price==null?'--':Number(p.current_price).toFixed(6)}</td>
   </tr>
  `).join('')||'<tr><td colspan="4">Nenhuma posicao aberta</td></tr>';

  $('history').innerHTML=(h.trades||[]).map(t=>`
   <tr>
    <td>${String(t.created_at||'').replace('T',' ').slice(0,16)}</td>
    <td>${t.symbol||t.asset}</td>
    <td>${t.side}</td>
    <td>${money(t.side==='COMPRA'?(t.net_usd??t.gross_usd):t.net_usd)}</td>
    <td>${money(t.side==='COMPRA'?0:t.realized_pnl_usd??t.pnl)}</td>
    <td>${t.reason}</td>
   </tr>
  `).join('')||'<tr><td colspan="6">Sem operacoes</td></tr>';

 }catch(e){
  $('connection').textContent='FALHA DE CONEXAO';
  $('connection').className='pill bad';
  $('status').textContent=e.message;
 }
}

setButtons(false);
$('token').value=token();

if(token()){
 validateToken();
}

refresh();
setInterval(refresh,15000);
</script>
</body>
</html>"""


@app.get("/", response_class=HTMLResponse)
def home():
    return HTML_PAGE


@app.get("/api/health")
def health():
    wallet = wallet_row()

    return {
        "status": "online",
        "app": APP_NAME,
        "version": APP_VERSION,
        "exchange": "kraken",
        "quote_currency": QUOTE,
        "database": (
            "connected" if wallet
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
        "orders_enabled": bool(
            LIVE_TRADING_ENABLED
            and ctl["armed"]
            and not ctl["emergency_stop"]
        ),
        "last_scan": last_scan,
        "app_token_configured": bool(APP_TOKEN)
    }


@app.get("/api/markets")
def markets():
    if last_scan_result:
        return last_scan_result

    out = []

    for asset in ASSETS:
        try:
            out.append(analyze_market(asset))

        except Exception as exc:
            out.append({
                "asset": asset,
                "symbol": symbol_for(asset),
                "signal": "ERRO",
                "error": str(exc)
            })

    return out


@app.post("/api/scan")
async def scan(
    x_app_token: Optional[str] = Header(default=None)
):
    require_token(x_app_token)

    results = await run_simulation_scan(
        source="manual"
    )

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
    require_token(x_app_token)

    global monitor_running, monitor_task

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

    logger.info(
        "Monitor iniciado por solicitacao autenticada."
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
    require_token(x_app_token)

    global monitor_running

    monitor_running = False
    monitor_stop_event.set()

    if monitor_task and not monitor_task.done():
        await monitor_task

    logger.info(
        "Monitor parado por solicitacao autenticada."
    )

    return {
        "status": "stopped",
        "live_orders_affected": False
    }


@app.get("/api/simulation")
def simulation():
    wallet = wallet_row()

    if not wallet:
        raise HTTPException(
            status_code=503,
            detail="Carteira simulada nao inicializada."
        )

    cash = as_float(wallet.get("cash_usd"))
    initial = as_float(wallet.get("initial_capital_usd"))

    gross_total = 0.0
    fee_total = 0.0
    errors = []
    details = []

    for p in get_positions():
        sym = p.get("symbol") or symbol_for(p["asset"])
        qty = as_float(p["quantity"])
        cost = as_float(
            p.get("cost_usd") or p.get("invested")
        )

        try:
            ticker = public_exchange.fetch_ticker(sym)
            price = as_float(ticker.get("last"))

            if price <= 0:
                raise RuntimeError("Preco invalido")

            gross = qty * price
            fee = gross * FEE_PERCENT
            net = gross - fee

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
                "net_usd": net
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
    trades = db_execute("""
        SELECT *,
            CASE
                WHEN UPPER(side)='COMPRA' THEN 0.0
                ELSE pnl
            END AS realized_pnl_usd
        FROM trades
        ORDER BY id DESC
        LIMIT 100
    """, fetch="all")

    return jsonable_encoder({
        "trades": trades,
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

    except Exception as exc:
        logger.exception("Erro conta Kraken")

        raise HTTPException(
            status_code=502,
            detail=f"Falha ao consultar Kraken: {exc}"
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

    if not LIVE_TRADING_ENABLED:
        raise HTTPException(
            status_code=403,
            detail="LIVE_TRADING_ENABLED=false. Modulo real permanece bloqueado."
        )

    try:
        private_client().load_markets()
        private_client().fetch_balance()

    except Exception as exc:
        raise HTTPException(
            status_code=502,
            detail=f"Validacao Kraken falhou: {exc}"
        )

    set_live_control(True, False)

    return {
        "status": "armed",
        "max_order_usd": LIVE_MAX_ORDER_USD,
        "withdraw_permission_required": False
    }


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
        "new_orders_blocked": True,
        "warning": (
            "Ordens ja aceitas pela Kraken nao sao canceladas por esta rota. "
            "Verifique/cancele ordens abertas na Kraken."
        )
    }


@app.post("/api/live/order")
def live_order(
    request: LiveOrderRequest,
    x_app_token: Optional[str] = Header(default=None)
):
    require_token(x_app_token)

    asset = request.asset.upper().strip()
    side = request.side.lower().strip()

    if asset not in ASSETS:
        raise HTTPException(
            status_code=400,
            detail="Ativo nao permitido."
        )

    if side not in ("buy", "sell"):
        raise HTTPException(
            status_code=400,
            detail="side deve ser buy ou sell."
        )

    if (
        side == "buy"
        and (
            request.amount_usd is None
            or request.amount_usd > LIVE_MAX_ORDER_USD
        )
    ):
        raise HTTPException(
            status_code=400,
            detail=f"Compra limitada a US$ {LIVE_MAX_ORDER_USD:.2f}."
        )

    return execute_live_order(
        asset,
        side,
        request.amount_usd if side == "buy" else None,
        "MANUAL"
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
            "attachment; filename=autotrader-v5-2-0-backup.json"
        }
    )


@app.post("/api/reset-simulation")
def reset_simulation(
    x_app_token: Optional[str] = Header(default=None)
):
    require_token(x_app_token)

    raise HTTPException(
        status_code=403,
        detail="Reset desativado para proteger carteira e historico."
    )


@app.post("/api/order")
def old_order():
    raise HTTPException(
        status_code=403,
        detail="Rota antiga bloqueada. Use somente as rotas /api/live autenticadas."
    )
# =========================================================
# AUTOTRADER IA 5.2 - PAINEL E CANDLES PROFISSIONAIS
# =========================================================

@app.get("/app52", response_class=HTMLResponse)
def home_v52():
    dashboard_path = os.path.join(
        os.path.dirname(__file__),
        "dashboard_v52.html"
    )

    try:
        with open(dashboard_path, "r", encoding="utf-8") as f:
            return HTMLResponse(f.read())
    except OSError:
        raise HTTPException(
            status_code=500,
            detail="Painel AutoTrader IA 5.2 não encontrado."
        )


@app.get("/api/candles/{asset}")
def get_candles(
    asset: str,
    timeframe: str = "15m",
    limit: int = 200
):
    asset = asset.upper().strip()

    allowed_timeframes = [
        "5m", "15m", "1h", "4h", "1d"
    ]

    if asset not in ASSETS:
        raise HTTPException(
            status_code=400,
            detail="Ativo não permitido."
        )

    if timeframe not in allowed_timeframes:
        raise HTTPException(
            status_code=400,
            detail="Período gráfico não permitido."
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
        logger.exception(
            "Erro ao buscar candles de %s",
            asset
        )

        raise HTTPException(
            status_code=502,
            detail=f"Falha ao consultar candles da Kraken: {exc}"
        )
