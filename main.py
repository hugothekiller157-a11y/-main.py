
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


# =========================================================
# AUTOTRADER IA v4.4.4
# KRAKEN SPOT | USD | SIMULACAO
# COMPATIBILIDADE COM BANCO NEON ANTIGO
# =========================================================

APP_NAME = "AutoTrader IA"
APP_VERSION = "4.4.4"

QUOTE = "USD"

ASSETS = ["BTC", "ETH", "ADA", "SOL"]

TIMEFRAME = os.getenv("TIMEFRAME", "15m")

INITIAL_CAPITAL_BRL = float(
    os.getenv("INITIAL_CAPITAL_BRL", "100")
)

FEE_PERCENT = float(
    os.getenv("FEE_PERCENT", "0.0026")
)

RESERVE_PERCENT = 0.10
ALLOCATION_PER_ASSET = 0.225

STOP_LOSS_PERCENT = 0.02
TAKE_PROFIT_PERCENT = 0.04

COOLDOWN_MINUTES = 45
SCAN_INTERVAL_SECONDS = 60

# Ordens reais permanentemente bloqueadas.
ORDERS_ENABLED = False

DATABASE_URL = os.getenv("DATABASE_URL")
APP_TOKEN = os.getenv("APP_TOKEN", "")

KRAKEN_API_KEY = os.getenv("KRAKEN_API_KEY", "")
KRAKEN_API_SECRET = os.getenv("KRAKEN_API_SECRET", "")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s:%(name)s:%(message)s"
)

logger = logging.getLogger(APP_NAME)

pool = None
monitor_task = None
monitor_running = False

last_scan = None
last_scan_result = []


exchange = ccxt.kraken({
    "enableRateLimit": True,
    "timeout": 20000
})


# =========================================================
# FUNCOES AUXILIARES
# =========================================================

def as_float(value, default=0.0):
    if value is None:
        return default

    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def now_utc():
    return datetime.now(timezone.utc)


def now_iso():
    return now_utc().isoformat()


def get_symbol(asset):
    return f"{asset}/{QUOTE}"


def normalize_wallet(row):
    if not row:
        return None

    row = dict(row)

    fields = [
        "initial_capital_brl",
        "usd_brl_rate_at_start",
        "initial_capital_usd",
        "cash_usd",
        "cash",
        "initial_usd",
        "initial_brl",
        "fx"
    ]

    for field in fields:
        if row.get(field) is not None:
            row[field] = as_float(row[field])

    return row


def normalize_position(row):
    if not row:
        return None

    row = dict(row)

    for field in [
        "quantity",
        "entry_price",
        "cost_usd",
        "invested",
        "stop_price",
        "take_price"
    ]:
        if row.get(field) is not None:
            row[field] = as_float(row[field])

    return row


# =========================================================
# BANCO DE DADOS
# =========================================================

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


def wallet_row():
    row = db_execute(
        "SELECT * FROM wallet WHERE id = 1",
        fetch="one"
    )

    return normalize_wallet(row)


def get_positions():
    rows = db_execute(
        """
        SELECT *
        FROM positions
        ORDER BY opened_at
        """,
        fetch="all"
    )

    return [normalize_position(row) for row in rows]


def initialize_database():
    global pool

    if not DATABASE_URL:
        raise RuntimeError("DATABASE_URL nao configurada.")

    pool = ConnectionPool(
        conninfo=DATABASE_URL,
        min_size=1,
        max_size=5,
        kwargs={"row_factory": dict_row},
        open=True
    )

    # -----------------------------------------------------
    # WALLET
    # -----------------------------------------------------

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

    # -----------------------------------------------------
    # POSITIONS
    # -----------------------------------------------------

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

    # Adiciona colunas sem apagar as antigas.
    db_execute("""
        ALTER TABLE positions
        ADD COLUMN IF NOT EXISTS id BIGSERIAL
    """)

    db_execute("""
        ALTER TABLE positions
        ADD COLUMN IF NOT EXISTS cost_usd DOUBLE PRECISION
    """)

    # -----------------------------------------------------
    # TRADES
    # -----------------------------------------------------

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

    db_execute("""
        ALTER TABLE trades
        ADD COLUMN IF NOT EXISTS symbol TEXT
    """)

    db_execute("""
        ALTER TABLE trades
        ADD COLUMN IF NOT EXISTS gross_usd DOUBLE PRECISION
    """)

    db_execute("""
        ALTER TABLE trades
        ADD COLUMN IF NOT EXISTS fee_usd DOUBLE PRECISION
    """)

    db_execute("""
        ALTER TABLE trades
        ADD COLUMN IF NOT EXISTS net_usd DOUBLE PRECISION
    """)

    # -----------------------------------------------------
    # COOLDOWNS
    # -----------------------------------------------------

    db_execute("""
        CREATE TABLE IF NOT EXISTS cooldowns (
            asset TEXT NOT NULL,
            symbol TEXT,
            until_at TEXT NOT NULL,
            reason TEXT NOT NULL
        )
    """)

    db_execute("""
        ALTER TABLE cooldowns
        ADD COLUMN IF NOT EXISTS symbol TEXT
    """)

    # -----------------------------------------------------
    # COMPATIBILIDADE COM REGISTROS ANTIGOS
    # -----------------------------------------------------

    db_execute("""
        UPDATE positions
        SET cost_usd = invested
        WHERE cost_usd IS NULL
    """)

    db_execute("""
        UPDATE positions
        SET symbol = asset || '/USD'
        WHERE symbol IS NULL
          AND asset IS NOT NULL
    """)

    db_execute("""
        UPDATE trades
        SET symbol = asset || '/USD'
        WHERE symbol IS NULL
          AND asset IS NOT NULL
    """)

    db_execute("""
        UPDATE trades
        SET gross_usd = price * quantity
        WHERE gross_usd IS NULL
    """)

    db_execute("""
        UPDATE trades
        SET fee_usd = fee
        WHERE fee_usd IS NULL
    """)

    db_execute("""
        UPDATE trades
        SET net_usd = gross_usd - fee_usd
        WHERE net_usd IS NULL
    """)

    db_execute("""
        UPDATE cooldowns
        SET symbol = asset || '/USD'
        WHERE symbol IS NULL
          AND asset IS NOT NULL
    """)

    # -----------------------------------------------------
    # CARTEIRA
    # -----------------------------------------------------

    wallet = wallet_row()

    if not wallet:
        rate = get_usd_brl()

        initial_usd = INITIAL_CAPITAL_BRL / rate

        db_execute("""
            INSERT INTO wallet (
                id,
                currency,
                initial_capital_brl,
                usd_brl_rate_at_start,
                initial_capital_usd,
                cash_usd
            )
            VALUES (1, 'USD', %s, %s, %s, %s)
        """, (
            INITIAL_CAPITAL_BRL,
            rate,
            initial_usd,
            initial_usd
        ))

        logger.info(
            "Carteira criada: R$ %.2f / USD %.4f",
            INITIAL_CAPITAL_BRL,
            initial_usd
        )

    else:
        logger.info(
            "Carteira existente preservada: USD %.4f",
            as_float(wallet.get("cash_usd"))
        )

    logger.info("Banco Neon conectado e validado.")


# =========================================================
# COTACAO USD/BRL
# =========================================================

def get_usd_brl():
    configured = os.getenv("USD_BRL_RATE", "").strip()

    if configured:
        rate = as_float(configured)

        if rate > 0:
            return rate

    urls = [
        "https://open.er-api.com/v6/latest/USD",
        "https://api.frankfurter.app/latest?from=USD&to=BRL"
    ]

    for url in urls:
        try:
            request = urllib.request.Request(
                url,
                headers={"User-Agent": "AutoTraderIA/4.4.4"}
            )

            with urllib.request.urlopen(
                request,
                timeout=10
            ) as response:

                data = json.loads(
                    response.read().decode("utf-8")
                )

            rate = as_float(data.get("rates", {}).get("BRL"))

            if rate > 0:
                logger.info(
                    "Cotacao USD/BRL: %.4f",
                    rate
                )

                return rate

        except Exception as exc:
            logger.warning(
                "Falha cotacao USD/BRL: %s",
                exc
            )

    raise RuntimeError(
        "Nao foi possivel obter USD/BRL."
    )


# =========================================================
# INDICADORES
# =========================================================

def calculate_ema(values, period):
    if len(values) < period:
        return None

    multiplier = 2 / (period + 1)

    ema = sum(values[:period]) / period

    for value in values[period:]:
        ema = (
            value * multiplier
            + ema * (1 - multiplier)
        )

    return ema


def calculate_rsi(values, period=14):
    if len(values) <= period:
        return None

    gains = []
    losses = []

    for index in range(1, len(values)):
        change = values[index] - values[index - 1]

        gains.append(max(change, 0))
        losses.append(abs(min(change, 0)))

    average_gain = sum(gains[:period]) / period
    average_loss = sum(losses[:period]) / period

    for index in range(period, len(gains)):
        average_gain = (
            average_gain * (period - 1)
            + gains[index]
        ) / period

        average_loss = (
            average_loss * (period - 1)
            + losses[index]
        ) / period

    if average_loss == 0:
        return 100.0

    rs = average_gain / average_loss

    return 100 - (100 / (1 + rs))


# =========================================================
# KRAKEN
# =========================================================

def fetch_market_data(asset):
    symbol = get_symbol(asset)

    candles = exchange.fetch_ohlcv(
        symbol,
        timeframe=TIMEFRAME,
        limit=230
    )

    # Ignora a vela ainda em formacao.
    if len(candles) > 1:
        candles = candles[:-1]

    if len(candles) < 201:
        raise RuntimeError(
            "Historico insuficiente para indicadores."
        )

    closes = [
        as_float(candle[4])
        for candle in candles
    ]

    return {
        "symbol": symbol,
        "price": closes[-1],
        "ema9": calculate_ema(closes, 9),
        "ema21": calculate_ema(closes, 21),
        "ema200": calculate_ema(closes, 200),
        "rsi": calculate_rsi(closes, 14)
    }


def analyze_market(asset):
    data = fetch_market_data(asset)

    price = data["price"]
    ema9 = data["ema9"]
    ema21 = data["ema21"]
    ema200 = data["ema200"]
    rsi = data["rsi"]

    signal = "NEUTRO"

    if all(
        value is not None
        for value in [ema9, ema21, ema200, rsi]
    ):

        if (
            ema9 > ema21
            and price > ema200
            and 40 <= rsi <= 68
        ):
            signal = "COMPRA"

        elif (
            ema9 < ema21
            or price < ema200
            or rsi >= 75
        ):
            signal = "VENDA"

    return {
        "asset": asset,
        "symbol": data["symbol"],
        "price": price,
        "ema9": ema9,
        "ema21": ema21,
        "ema200": ema200,
        "rsi": rsi,
        "signal": signal,
        "time": now_iso()
    }


# =========================================================
# POSICOES
# =========================================================

def get_position(asset):
    symbol = get_symbol(asset)

    row = db_execute("""
        SELECT *
        FROM positions
        WHERE symbol = %s
           OR asset = %s
        LIMIT 1
    """, (
        symbol,
        asset
    ), fetch="one")

    return normalize_position(row)


def get_cooldown(asset):
    symbol = get_symbol(asset)

    row = db_execute("""
        SELECT *
        FROM cooldowns
        WHERE symbol = %s
           OR asset = %s
        LIMIT 1
    """, (
        symbol,
        asset
    ), fetch="one")

    if not row:
        return False

    value = row.get("until_at")

    try:
        if isinstance(value, datetime):
            until = value
        else:
            until = datetime.fromisoformat(
                str(value).replace("Z", "+00:00")
            )

        if until.tzinfo is None:
            until = until.replace(tzinfo=timezone.utc)

        return now_utc() < until

    except Exception:
        logger.warning(
            "Cooldown invalido para %s",
            asset
        )

        return False


def set_cooldown(asset, reason):
    symbol = get_symbol(asset)

    until = (
        now_utc()
        + timedelta(minutes=COOLDOWN_MINUTES)
    ).isoformat()

    # Mantem compatibilidade com asset e symbol.
    db_execute("""
        DELETE FROM cooldowns
        WHERE asset = %s
           OR symbol = %s
    """, (
        asset,
        symbol
    ))

    db_execute("""
        INSERT INTO cooldowns (
            asset,
            symbol,
            until_at,
            reason
        )
        VALUES (%s, %s, %s, %s)
    """, (
        asset,
        symbol,
        until,
        reason
    ))


def clear_cooldown(asset):
    symbol = get_symbol(asset)

    db_execute("""
        DELETE FROM cooldowns
        WHERE asset = %s
           OR symbol = %s
    """, (
        asset,
        symbol
    ))


# =========================================================
# REGISTRO DE OPERACOES
# =========================================================

def record_trade(
    asset,
    side,
    quantity,
    price,
    gross,
    fee,
    net,
    reason
):
    symbol = get_symbol(asset)

    # Preenche os campos antigos e novos.
    # Os campos antigos NOT NULL continuam atendidos.

    db_execute("""
        INSERT INTO trades (
            asset,
            symbol,
            side,
            price,
            quantity,
            fee,
            pnl,
            gross_usd,
            fee_usd,
            net_usd,
            reason,
            created_at
        )
        VALUES (
            %s, %s, %s, %s, %s, %s, %s,
            %s, %s, %s, %s, %s
        )
    """, (
        asset,
        symbol,
        side,
        price,
        quantity,
        fee,
        net - gross,
        gross,
        fee,
        net,
        reason,
        now_iso()
    ))


# =========================================================
# COMPRA SIMULADA
# =========================================================

def simulate_buy(asset, price):
    wallet = wallet_row()

    if not wallet:
        raise RuntimeError("Carteira nao inicializada.")

    if get_position(asset):
        return {
            "status": "ignored",
            "reason": "Posicao ja aberta."
        }

    if get_cooldown(asset):
        return {
            "status": "ignored",
            "reason": "Ativo em cooldown."
        }

    initial = as_float(
        wallet["initial_capital_usd"]
    )

    cash = as_float(
        wallet["cash_usd"]
    )

    reserve = initial * RESERVE_PERCENT

    available = max(
        0.0,
        cash - reserve
    )

    allocation = (
        initial * ALLOCATION_PER_ASSET
    )

    total_cost = min(
        available,
        allocation
    )

    if total_cost <= 0:
        return {
            "status": "ignored",
            "reason": "Saldo insuficiente."
        }

    fee = total_cost * FEE_PERCENT

    gross = total_cost - fee

    if gross <= 0 or price <= 0:
        return {
            "status": "ignored",
            "reason": "Valor de compra invalido."
        }

    quantity = gross / price

    stop_price = price * (
        1 - STOP_LOSS_PERCENT
    )

    take_price = price * (
        1 + TAKE_PROFIT_PERCENT
    )

    symbol = get_symbol(asset)

    # Campos antigos e novos.
    db_execute("""
        INSERT INTO positions (
            asset,
            symbol,
            quantity,
            entry_price,
            stop_price,
            take_price,
            invested,
            cost_usd,
            opened_at
        )
        VALUES (
            %s, %s, %s, %s, %s, %s, %s, %s, %s
        )
    """, (
        asset,
        symbol,
        quantity,
        price,
        stop_price,
        take_price,
        total_cost,
        total_cost,
        now_iso()
    ))

    db_execute("""
        UPDATE wallet
        SET cash_usd = cash_usd - %s
        WHERE id = 1
    """, (total_cost,))

    record_trade(
        asset,
        "COMPRA",
        quantity,
        price,
        gross,
        fee,
        total_cost,
        "SINAL_COMPRA"
    )

    clear_cooldown(asset)

    logger.info(
        "COMPRA SIMULADA %s | quantidade %.8f",
        symbol,
        quantity
    )

    return {
        "status": "success",
        "side": "COMPRA",
        "symbol": symbol,
        "quantity": quantity,
        "price": price,
        "gross_usd": gross,
        "fee_usd": fee,
        "total_usd": total_cost
    }


# =========================================================
# VENDA SIMULADA
# =========================================================

def simulate_sell(asset, price, reason):
    position = get_position(asset)

    if not position:
        return {
            "status": "ignored",
            "reason": "Posicao nao encontrada."
        }

    quantity = as_float(
        position["quantity"]
    )

    gross = quantity * price

    fee = gross * FEE_PERCENT

    net = gross - fee

    symbol = get_symbol(asset)

    db_execute("""
        UPDATE wallet
        SET cash_usd = cash_usd + %s
        WHERE id = 1
    """, (net,))

    db_execute("""
        DELETE FROM positions
        WHERE symbol = %s
           OR asset = %s
    """, (
        symbol,
        asset
    ))

    record_trade(
        asset,
        "VENDA",
        quantity,
        price,
        gross,
        fee,
        net,
        reason
    )

    if reason == "STOP LOSS":
        set_cooldown(asset, reason)

    logger.info(
        "VENDA SIMULADA %s | %s | %.4f USD",
        symbol,
        reason,
        net
    )

    return {
        "status": "success",
        "side": "VENDA",
        "symbol": symbol,
        "quantity": quantity,
        "price": price,
        "gross_usd": gross,
        "fee_usd": fee,
        "net_usd": net,
        "reason": reason
    }


# =========================================================
# PROCESSAMENTO DE SINAIS
# =========================================================

def process_signal(result):
    asset = result["asset"]

    price = as_float(
        result["price"]
    )

    signal = result["signal"]

    position = get_position(asset)

    if position:
        entry = as_float(
            position["entry_price"]
        )

        change = (
            (price - entry) / entry
            if entry > 0
            else 0
        )

        if change <= -STOP_LOSS_PERCENT:
            return simulate_sell(
                asset,
                price,
                "STOP LOSS"
            )

        if change >= TAKE_PROFIT_PERCENT:
            return simulate_sell(
                asset,
                price,
                "TAKE PROFIT"
            )

        if signal == "VENDA":
            return simulate_sell(
                asset,
                price,
                "SINAL_VENDA"
            )

        return {
            "status": "holding",
            "symbol": get_symbol(asset),
            "change_percent": change * 100
        }

    if signal == "COMPRA":
        return simulate_buy(
            asset,
            price
        )

    return {
        "status": "waiting",
        "symbol": get_symbol(asset),
        "signal": signal
    }


# =========================================================
# VARREDURA DOS MERCADOS
# =========================================================

def scan_markets():
    global last_scan
    global last_scan_result

    results = []

    for asset in ASSETS:
        try:
            analysis = analyze_market(asset)

            operation = process_signal(
                analysis
            )

            analysis["operation"] = operation

            results.append(analysis)

        except Exception as exc:
            logger.exception(
                "Erro ao analisar %s",
                asset
            )

            results.append({
                "asset": asset,
                "symbol": get_symbol(asset),
                "signal": "ERRO",
                "error": str(exc),
                "time": now_iso()
            })

    last_scan = now_iso()
    last_scan_result = results

    return results


# =========================================================
# MONITORAMENTO AUTOMATICO
# =========================================================

async def monitor_loop():
    global monitor_running

    logger.info(
        "Monitoramento iniciado."
    )

    while monitor_running:
        try:
            await asyncio.to_thread(
                scan_markets
            )

        except Exception:
            logger.exception(
                "Erro no monitoramento."
            )

        await asyncio.sleep(
            SCAN_INTERVAL_SECONDS
        )

    logger.info(
        "Monitoramento encerrado."
    )


# =========================================================
# AUTENTICACAO
# =========================================================

def require_token(token):
    if not APP_TOKEN:
        raise HTTPException(
            status_code=503,
            detail="APP_TOKEN nao configurado."
        )

    if token != APP_TOKEN:
        raise HTTPException(
            status_code=401,
            detail="Token invalido."
        )


# =========================================================
# LIFESPAN
# =========================================================

@asynccontextmanager
async def lifespan(app: FastAPI):
    try:
        initialize_database()

    except Exception:
        logger.exception(
            "Falha na inicializacao."
        )
        raise

    yield

    global monitor_running
    global monitor_task

    monitor_running = False

    if monitor_task and not monitor_task.done():
        monitor_task.cancel()

    if pool:
        pool.close()


app = FastAPI(
    title=APP_NAME,
    version=APP_VERSION,
    lifespan=lifespan
)


# =========================================================
# PAINEL
# =========================================================

HTML_PAGE = """
<!DOCTYPE html>
<html lang="pt-BR">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>AutoTrader IA</title>

<style>
* { box-sizing: border-box; }

body {
    margin: 0;
    padding: 18px;
    background: #0b1220;
    color: #e5e7eb;
    font-family: Arial, sans-serif;
}

.container {
    max-width: 950px;
    margin: auto;
}

h1 { color: #38bdf8; }

.card {
    background: #172235;
    border: 1px solid #26364d;
    border-radius: 12px;
    padding: 16px;
    margin: 12px 0;
}

button {
    border: 0;
    border-radius: 8px;
    padding: 12px 18px;
    margin: 5px;
    font-weight: bold;
    cursor: pointer;
}

.start { background: #16a34a; color: white; }
.stop { background: #dc2626; color: white; }
.scan { background: #2563eb; color: white; }

.value {
    font-size: 24px;
    font-weight: bold;
    color: #38bdf8;
}

small { color: #94a3b8; }

.good { color: #4ade80; }
.bad { color: #f87171; }

</style>
</head>

<body>

<div class="container">

<h1>AutoTrader IA</h1>
<p>Kraken Spot | USD | Simulacao</p>

<div class="card">
<h3>Status do robo</h3>
<div id="status">Carregando...</div>

<button class="start" onclick="startBot()">INICIAR</button>
<button class="stop" onclick="stopBot()">PARAR</button>
<button class="scan" onclick="scan()">ANALISAR AGORA</button>
</div>

<div class="card">
<h3>Carteira simulada</h3>

<p>Saldo disponivel:
<span class="value" id="cash">--</span></p>

<p>Patrimonio liquido:
<span class="value" id="equity">--</span></p>

<p>Resultado:
<span id="profit">--</span></p>

<small id="valuation"></small>
</div>

<div class="card">
<h3>Mercados</h3>
<div id="markets">Carregando...</div>
</div>

<div class="card">
<h3>Posicoes abertas</h3>
<div id="positions">Carregando...</div>
</div>

<div class="card">
<h3>Historico</h3>
<div id="history">Carregando...</div>
</div>

<div class="card">
<small>
Versao 4.4.4.
Somente simulacao.
Ordens reais desativadas.
</small>
</div>

</div>

<script>

async function api(path, method = "GET") {
    const response = await fetch(path, {
        method: method
    });

    const data = await response.json();

    if (!response.ok) {
        throw new Error(
            data.detail || "Erro na solicitacao."
        );
    }

    return data;
}

function money(value) {
    if (value === null || value === undefined) {
        return "--";
    }

    return Number(value).toFixed(4) + " USD";
}

async function refresh() {
    try {
        const status = await api("/api/status");

        document.getElementById("status").innerHTML =
            status.running
            ? '<span class="good">MONITORAMENTO ATIVO</span>'
            : '<span class="bad">MONITORAMENTO PARADO</span>';

        const simulation = await api("/api/simulation");

        document.getElementById("cash").textContent =
            money(simulation.cash_usd);

        document.getElementById("equity").textContent =
            money(simulation.equity_usd);

        document.getElementById("profit").textContent =
            money(simulation.profit_usd);

        document.getElementById("valuation").textContent =
            simulation.valuation_complete
            ? "Avaliacao atualizada."
            : "Avaliacao incompleta: " +
              (simulation.valuation_errors || []).join("; ");

        const positions = simulation.positions || [];

        document.getElementById("positions").innerHTML =
            positions.length
            ? positions.map(p =>
                `<p>${p.symbol} |
                Quantidade: ${Number(p.quantity).toFixed(8)} |
                Entrada: ${money(p.cost_usd)}</p>`
              ).join("")
            : "Nenhuma posicao aberta.";

        const markets = await api("/api/markets");

        document.getElementById("markets").innerHTML =
            markets.map(m =>
                `<p>${m.symbol} |
                ${m.signal} |
                Preco: ${Number(m.price || 0).toFixed(4)} |
                RSI: ${Number(m.rsi || 0).toFixed(2)}
                ${m.error ? "| " + m.error : ""}</p>`
            ).join("");

        const history = await api("/api/history");

        document.getElementById("history").innerHTML =
            history.trades.map(t =>
                `<p>${t.symbol || t.asset} |
                ${t.side} |
                ${money(t.net_usd)} |
                ${t.reason || ""}</p>`
            ).join("") || "Nenhuma operacao registrada.";

    } catch (error) {
        document.getElementById("status").textContent =
            "Erro: " + error.message;
    }
}

async function startBot() {
    try {
        await api("/api/start", "POST");
        await refresh();
    } catch (error) {
        alert(error.message);
    }
}

async function stopBot() {
    try {
        await api("/api/stop", "POST");
        await refresh();
    } catch (error) {
        alert(error.message);
    }
}

async function scan() {
    try {
        await api("/api/scan", "POST");
        await refresh();
    } catch (error) {
        alert(error.message);
    }
}

refresh();

setInterval(refresh, 15000);

</script>

</body>
</html>
"""


# =========================================================
# ROTAS
# =========================================================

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
            "connected"
            if wallet
            else "connected_wallet_missing"
        ),
        "time": now_iso()
    }


@app.get("/api/status")
def status():
    return {
        "app": APP_NAME,
        "version": APP_VERSION,
        "exchange": "Kraken",
        "market_type": "Spot",
        "quote_currency": QUOTE,
        "assets": ASSETS,
        "timeframe": TIMEFRAME,
        "running": monitor_running,
        "orders_enabled": ORDERS_ENABLED,
        "simulation_enabled": True,
        "reserve_percent": RESERVE_PERCENT * 100,
        "allocation_per_asset_percent": (
            ALLOCATION_PER_ASSET * 100
        ),
        "stop_loss_cooldown_minutes": COOLDOWN_MINUTES,
        "last_scan": last_scan
    }


@app.get("/api/markets")
def markets():
    if last_scan_result:
        return last_scan_result

    results = []

    for asset in ASSETS:
        try:
            results.append(
                analyze_market(asset)
            )

        except Exception as exc:
            results.append({
                "asset": asset,
                "symbol": get_symbol(asset),
                "signal": "ERRO",
                "error": str(exc),
                "time": now_iso()
            })

    return results


@app.post("/api/scan")
async def scan():
    results = await asyncio.to_thread(
        scan_markets
    )

    return {
        "status": "success",
        "count": len(results),
        "results": results,
        "time": last_scan
    }


@app.post("/api/start")
async def start():
    global monitor_running
    global monitor_task

    if monitor_running:
        return {
            "status": "already_running"
        }

    monitor_running = True

    monitor_task = asyncio.create_task(
        monitor_loop()
    )

    return {
        "status": "started",
        "simulation_enabled": True,
        "orders_enabled": False
    }


@app.post("/api/stop")
async def stop():
    global monitor_running

    monitor_running = False

    return {
        "status": "stopping"
    }


# =========================================================
# SIMULACAO
# =========================================================

@app.get("/api/simulation")
def simulation():
    wallet = wallet_row()

    if not wallet:
        raise HTTPException(
            status_code=503,
            detail="Carteira nao inicializada."
        )

    cash = as_float(
        wallet["cash_usd"]
    )

    initial = as_float(
        wallet["initial_capital_usd"]
    )

    positions = get_positions()

    gross_total = 0.0
    fee_total = 0.0

    valuation_errors = []
    position_results = []

    for position in positions:
        symbol = (
            position.get("symbol")
            or get_symbol(position["asset"])
        )

        quantity = as_float(
            position["quantity"]
        )

        cost = as_float(
            position.get("cost_usd")
            or position.get("invested")
        )

        try:
            ticker = exchange.fetch_ticker(symbol)

            price = as_float(
                ticker.get("last")
            )

            if price <= 0:
                raise RuntimeError(
                    "Preco de mercado invalido."
                )

            gross = quantity * price

            fee = gross * FEE_PERCENT

            net = gross - fee

            gross_total += gross
            fee_total += fee

            position_results.append({
                "asset": position.get("asset"),
                "symbol": symbol,
                "quantity": quantity,
                "entry_price": as_float(
                    position["entry_price"]
                ),
                "cost_usd": cost,
                "current_price": price,
                "gross_usd": gross,
                "estimated_sell_fee_usd": fee,
                "net_usd": net
            })

        except Exception as exc:
            valuation_errors.append(
                f"{symbol}: {str(exc)}"
            )

            position_results.append({
                "asset": position.get("asset"),
                "symbol": symbol,
                "quantity": quantity,
                "cost_usd": cost,
                "valuation_error": str(exc)
            })

    valuation_complete = (
        len(valuation_errors) == 0
    )

    if valuation_complete:
        equity = (
            cash
            + gross_total
            - fee_total
        )

        profit = equity - initial

        profit_percent = (
            profit / initial * 100
            if initial > 0
            else 0
        )

    else:
        equity = None
        profit = None
        profit_percent = None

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
        "profit_percent": profit_percent,
        "valuation_complete": valuation_complete,
        "valuation_errors": valuation_errors,
        "positions": position_results,
        "time": now_iso()
    }


# =========================================================
# HISTORICO
# =========================================================

@app.get("/api/history")
def history():
    trades = db_execute("""
        SELECT *
        FROM trades
        ORDER BY id DESC
        LIMIT 100
    """, fetch="all")

    positions = get_positions()

    return jsonable_encoder({
        "trades": trades,
        "positions": positions
    })


# =========================================================
# BACKUP
# =========================================================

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
        "backup_time": now_iso()
    }

    return JSONResponse(
        content=jsonable_encoder(data),
        headers={
            "Content-Disposition":
            "attachment; filename=autotrader-backup.json"
        }
    )


# =========================================================
# RESET DESATIVADO
# =========================================================

@app.post("/api/reset-simulation")
def reset_simulation(
    x_app_token: Optional[str] = Header(default=None)
):
    require_token(x_app_token)

    raise HTTPException(
        status_code=403,
        detail=(
            "Reset desativado para proteger "
            "a carteira e o historico."
        )
    )


# =========================================================
# CONTA KRAKEN - SOMENTE LEITURA
# =========================================================

@app.get("/api/account")
def account(
    x_app_token: Optional[str] = Header(default=None)
):
    require_token(x_app_token)

    if not KRAKEN_API_KEY or not KRAKEN_API_SECRET:
        raise HTTPException(
            status_code=503,
            detail="Credenciais Kraken nao configuradas."
        )

    private_exchange = ccxt.kraken({
        "apiKey": KRAKEN_API_KEY,
        "secret": KRAKEN_API_SECRET,
        "enableRateLimit": True,
        "timeout": 20000
    })

    try:
        balance = private_exchange.fetch_balance()

        return {
            "exchange": "Kraken",
            "mode": "read_only",
            "orders_enabled": False,
            "balances": balance.get("total", {}),
            "time": now_iso()
        }

    except Exception as exc:
        logger.exception(
            "Erro ao consultar conta Kraken."
        )

        raise HTTPException(
            status_code=502,
            detail=str(exc)
        )


# =========================================================
# ORDENS REAIS BLOQUEADAS
# =========================================================

@app.post("/api/order")
def order():
    raise HTTPException(
        status_code=403,
        detail=(
            "Ordens reais desativadas. "
            "Esta versao opera somente em simulacao."
        )
    )
