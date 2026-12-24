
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
# AUTOTRADER IA v4.4.3
# KRAKEN SPOT | USD | SIMULAÇÃO
# =========================================================

APP_NAME = "AutoTrader IA"
APP_VERSION = "4.4.3"

QUOTE = "USD"
ASSETS = ["BTC", "ETH", "ADA", "SOL"]
TIMEFRAME = os.getenv("TIMEFRAME", "15m")

INITIAL_CAPITAL_BRL = float(os.getenv("INITIAL_CAPITAL_BRL", "100"))
FEE_PERCENT = float(os.getenv("FEE_PERCENT", "0.0026"))

RESERVE_PERCENT = 0.10
ALLOCATION_PER_ASSET = 0.225

STOP_LOSS_PERCENT = 0.02
TAKE_PROFIT_PERCENT = 0.04
COOLDOWN_MINUTES = 45

SCAN_INTERVAL_SECONDS = 60

# Segurança: operações reais continuam desativadas.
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
    "timeout": 20000,
})


# =========================================================
# CONVERSÃO DE VALORES
# =========================================================

def as_float(value, default=0.0):
    """
    Converte Decimal, int ou string para float.
    Evita erros de operações Decimal + float.
    """
    if value is None:
        return default

    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def utc_now():
    return datetime.now(timezone.utc)


def iso_now():
    return utc_now().isoformat()


def normalize_wallet(row):
    if not row:
        return None

    row = dict(row)

    numeric_fields = [
        "initial_capital_brl",
        "usd_brl_rate_at_start",
        "initial_capital_usd",
        "cash_usd",
        "cash",
        "initial_usd",
        "initial_brl",
        "fx",
    ]

    for field in numeric_fields:
        if row.get(field) is not None:
            row[field] = as_float(row[field])

    return row


def normalize_position(row):
    row = dict(row)

    for field in ["quantity", "entry_price", "cost_usd"]:
        if row.get(field) is not None:
            row[field] = as_float(row[field])

    return row


# =========================================================
# BANCO DE DADOS
# =========================================================

def get_connection():
    if pool is None:
        raise RuntimeError("Banco de dados não inicializado.")

    return pool.connection()


def db_execute(query, params=None, fetch=None):
    """
    Executa SQL com commit automático.
    fetch pode ser: one, all ou None.
    """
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
        "SELECT * FROM positions ORDER BY opened_at",
        fetch="all"
    )

    return [normalize_position(row) for row in rows]


def initialize_database():
    global pool

    if not DATABASE_URL:
        raise RuntimeError("DATABASE_URL não configurada no ambiente.")

    pool = ConnectionPool(
        conninfo=DATABASE_URL,
        min_size=1,
        max_size=5,
        kwargs={"row_factory": dict_row},
        open=True,
    )

    # Cria as tabelas somente quando não existem.
    # Não apaga nem reinicializa dados existentes.

    db_execute("""
        CREATE TABLE IF NOT EXISTS wallet (
            id INTEGER PRIMARY KEY,
            currency TEXT NOT NULL DEFAULT 'USD',
            initial_capital_brl NUMERIC NOT NULL,
            usd_brl_rate_at_start NUMERIC NOT NULL,
            initial_capital_usd NUMERIC NOT NULL,
            cash_usd NUMERIC NOT NULL,
            created_at TIMESTAMPTZ DEFAULT NOW()
        )
    """)

    db_execute("""
        CREATE TABLE IF NOT EXISTS positions (
            id BIGSERIAL PRIMARY KEY,
            symbol TEXT NOT NULL,
            quantity NUMERIC NOT NULL,
            entry_price NUMERIC NOT NULL,
            cost_usd NUMERIC NOT NULL,
            opened_at TIMESTAMPTZ DEFAULT NOW()
        )
    """)

    db_execute("""
        CREATE TABLE IF NOT EXISTS trades (
            id BIGSERIAL PRIMARY KEY,
            symbol TEXT NOT NULL,
            side TEXT NOT NULL,
            quantity NUMERIC NOT NULL,
            price NUMERIC NOT NULL,
            gross_usd NUMERIC NOT NULL,
            fee_usd NUMERIC NOT NULL,
            net_usd NUMERIC NOT NULL,
            reason TEXT,
            created_at TIMESTAMPTZ DEFAULT NOW()
        )
    """)

    db_execute("""
        CREATE TABLE IF NOT EXISTS cooldowns (
            symbol TEXT PRIMARY KEY,
            until_at TIMESTAMPTZ NOT NULL
        )
    """)

    # Preserva a carteira que já existe.
    existing = wallet_row()

    if not existing:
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
            "Carteira inicial criada: R$ %.2f / USD %.4f",
            INITIAL_CAPITAL_BRL,
            initial_usd
        )
    else:
        logger.info(
            "Carteira existente preservada. Saldo USD: %.4f",
            existing["cash_usd"]
        )

    logger.info("Banco Neon conectado e validado.")


# =========================================================
# COTAÇÃO DO DÓLAR
# =========================================================

def get_usd_brl():
    configured = os.getenv("USD_BRL_RATE", "").strip()

    if configured:
        try:
            rate = float(configured)

            if rate > 0:
                return rate

            logger.warning("USD_BRL_RATE inválida.")
        except ValueError:
            logger.warning("USD_BRL_RATE inválida.")

    urls = [
        "https://open.er-api.com/v6/latest/USD",
        "https://api.frankfurter.app/latest?from=USD&to=BRL",
    ]

    for url in urls:
        try:
            request = urllib.request.Request(
                url,
                headers={"User-Agent": "AutoTraderIA/4.4.3"}
            )

            with urllib.request.urlopen(request, timeout=10) as response:
                data = json.loads(response.read().decode("utf-8"))

            if "rates" in data:
                rate = float(data["rates"]["BRL"])
            else:
                rate = float(data["rates"]["BRL"])

            if rate > 0:
                logger.info("Cotação USD/BRL obtida: %.4f", rate)
                return rate

        except Exception as exc:
            logger.warning("Falha ao consultar cotação: %s", exc)

    raise RuntimeError(
        "Não foi possível obter USD/BRL. Configure USD_BRL_RATE no Render."
    )


# =========================================================
# INDICADORES
# =========================================================

def calculate_ema(values, period):
    if len(values) < period:
        return None

    multiplier = 2 / (period + 1)

    ema = sum(values[:period]) / period

    for price in values[period:]:
        ema = (price * multiplier) + (ema * (1 - multiplier))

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
            (average_gain * (period - 1)) + gains[index]
        ) / period

        average_loss = (
            (average_loss * (period - 1)) + losses[index]
        ) / period

    if average_loss == 0:
        return 100.0

    relative_strength = average_gain / average_loss

    return 100 - (100 / (1 + relative_strength))


# =========================================================
# MERCADO KRAKEN
# =========================================================

def get_symbol(asset):
    return f"{asset}/{QUOTE}"


def fetch_market_data(asset):
    symbol = get_symbol(asset)

    candles = exchange.fetch_ohlcv(
        symbol,
        timeframe=TIMEFRAME,
        limit=230
    )

    # Ignora a vela ainda em formação.
    if len(candles) > 1:
        candles = candles[:-1]

    if len(candles) < 201:
        raise RuntimeError("Histórico insuficiente para indicadores.")

    closes = [float(candle[4]) for candle in candles]

    return {
        "symbol": symbol,
        "price": closes[-1],
        "ema9": calculate_ema(closes, 9),
        "ema21": calculate_ema(closes, 21),
        "ema200": calculate_ema(closes, 200),
        "rsi": calculate_rsi(closes, 14),
    }


def analyze_market(asset):
    data = fetch_market_data(asset)

    price = data["price"]
    ema9 = data["ema9"]
    ema21 = data["ema21"]
    ema200 = data["ema200"]
    rsi = data["rsi"]

    signal = "NEUTRO"

    if (
        ema9 is not None
        and ema21 is not None
        and ema200 is not None
        and rsi is not None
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
        "time": iso_now(),
    }


# =========================================================
# CONTROLE DE CARTEIRA E POSIÇÕES
# =========================================================

def get_position(asset):
    return db_execute(
        """
        SELECT * FROM positions
        WHERE symbol = %s
        ORDER BY opened_at
        LIMIT 1
        """,
        (get_symbol(asset),),
        fetch="one"
    )


def get_cooldown(symbol):
    row = db_execute(
        """
        SELECT until_at FROM cooldowns
        WHERE symbol = %s
        """,
        (symbol,),
        fetch="one"
    )

    if not row:
        return False

    until_at = row["until_at"]

    if until_at.tzinfo is None:
        until_at = until_at.replace(tzinfo=timezone.utc)

    return utc_now() < until_at


def set_cooldown(symbol):
    until_at = utc_now() + timedelta(minutes=COOLDOWN_MINUTES)

    db_execute("""
        INSERT INTO cooldowns (symbol, until_at)
        VALUES (%s, %s)
        ON CONFLICT (symbol)
        DO UPDATE SET until_at = EXCLUDED.until_at
    """, (symbol, until_at))


def clear_cooldown(symbol):
    db_execute(
        "DELETE FROM cooldowns WHERE symbol = %s",
        (symbol,)
    )


def record_trade(
    symbol,
    side,
    quantity,
    price,
    gross,
    fee,
    net,
    reason
):
    db_execute("""
        INSERT INTO trades (
            symbol,
            side,
            quantity,
            price,
            gross_usd,
            fee_usd,
            net_usd,
            reason
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
    """, (
        symbol,
        side,
        quantity,
        price,
        gross,
        fee,
        net,
        reason
    ))


# =========================================================
# COMPRA SIMULADA
# =========================================================

def simulate_buy(asset, price):
    wallet = wallet_row()

    if not wallet:
        raise RuntimeError("Carteira não inicializada.")

    symbol = get_symbol(asset)

    if get_position(asset):
        return {"status": "ignored", "reason": "Posição já aberta."}

    if get_cooldown(symbol):
        return {"status": "ignored", "reason": "Ativo em período de espera."}

    initial = as_float(wallet["initial_capital_usd"])
    cash = as_float(wallet["cash_usd"])

    reserve = initial * RESERVE_PERCENT
    available = max(0.0, cash - reserve)

    allocation_limit = initial * ALLOCATION_PER_ASSET

    # Considera a taxa de compra dentro do limite.
    purchase_budget = min(
        available,
        allocation_limit
    )

    if purchase_budget <= 0:
        return {"status": "ignored", "reason": "Saldo disponível insuficiente."}

    fee = purchase_budget * FEE_PERCENT
    gross = purchase_budget - fee

    if gross <= 0:
        return {"status": "ignored", "reason": "Valor insuficiente após taxa."}

    quantity = gross / price

    db_execute("""
        INSERT INTO positions (
            symbol,
            quantity,
            entry_price,
            cost_usd
        )
        VALUES (%s, %s, %s, %s)
    """, (
        symbol,
        quantity,
        price,
        purchase_budget
    ))

    db_execute("""
        UPDATE wallet
        SET cash_usd = cash_usd - %s
        WHERE id = 1
    """, (purchase_budget,))

    record_trade(
        symbol,
        "COMPRA",
        quantity,
        price,
        gross,
        fee,
        purchase_budget,
        "Sinal de compra"
    )

    clear_cooldown(symbol)

    logger.info(
        "COMPRA SIMULADA %s | quantidade %.8f | preço %.4f",
        symbol,
        quantity,
        price
    )

    return {
        "status": "success",
        "side": "COMPRA",
        "symbol": symbol,
        "quantity": quantity,
        "price": price,
        "gross_usd": gross,
        "fee_usd": fee,
        "total_usd": purchase_budget,
    }


# =========================================================
# VENDA SIMULADA
# =========================================================

def simulate_sell(asset, price, reason):
    symbol = get_symbol(asset)

    position = get_position(asset)

    if not position:
        return {"status": "ignored", "reason": "Não existe posição aberta."}

    position = normalize_position(position)

    quantity = position["quantity"]

    gross = quantity * price
    fee = gross * FEE_PERCENT
    net = gross - fee

    db_execute("""
        UPDATE wallet
        SET cash_usd = cash_usd + %s
        WHERE id = 1
    """, (net,))

    db_execute(
        "DELETE FROM positions WHERE id = %s",
        (position["id"],)
    )

    record_trade(
        symbol,
        "VENDA",
        quantity,
        price,
        gross,
        fee,
        net,
        reason
    )

    if reason == "STOP LOSS":
        set_cooldown(symbol)

    logger.info(
        "VENDA SIMULADA %s | motivo: %s | líquido: %.4f USD",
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
        "reason": reason,
    }


# =========================================================
# PROCESSAMENTO DOS SINAIS
# =========================================================

def process_signal(result):
    asset = result["asset"]
    price = as_float(result["price"])
    signal = result["signal"]

    position = get_position(asset)

    if position:
        position = normalize_position(position)

        entry = position["entry_price"]

        change = (price - entry) / entry

        if change <= -STOP_LOSS_PERCENT:
            return simulate_sell(asset, price, "STOP LOSS")

        if change >= TAKE_PROFIT_PERCENT:
            return simulate_sell(asset, price, "TAKE PROFIT")

        if signal == "VENDA":
            return simulate_sell(asset, price, "SINAL DE VENDA")

        return {
            "status": "holding",
            "symbol": get_symbol(asset),
            "change_percent": change * 100,
        }

    if signal == "COMPRA":
        return simulate_buy(asset, price)

    return {
        "status": "waiting",
        "symbol": get_symbol(asset),
        "signal": signal,
    }


# =========================================================
# VARREDURA
# =========================================================

def scan_markets():
    global last_scan, last_scan_result

    results = []

    for asset in ASSETS:
        try:
            analysis = analyze_market(asset)
            operation = process_signal(analysis)

            analysis["operation"] = operation

            results.append(analysis)

        except Exception as exc:
            logger.exception("Erro ao analisar %s", asset)

            results.append({
                "asset": asset,
                "symbol": get_symbol(asset),
                "signal": "ERRO",
                "error": str(exc),
                "time": iso_now(),
            })

    last_scan = iso_now()
    last_scan_result = results

    return results


async def monitor_loop():
    global monitor_running

    logger.info("Monitor automático iniciado.")

    while monitor_running:
        try:
            await asyncio.to_thread(scan_markets)
        except Exception:
            logger.exception("Erro na varredura automática.")

        await asyncio.sleep(SCAN_INTERVAL_SECONDS)

    logger.info("Monitor automático encerrado.")


# =========================================================
# AUTENTICAÇÃO
# =========================================================

def require_token(token):
    if not APP_TOKEN:
        raise HTTPException(
            status_code=503,
            detail="APP_TOKEN não configurado no Render."
        )

    if token != APP_TOKEN:
        raise HTTPException(
            status_code=401,
            detail="Token inválido."
        )


# =========================================================
# LIFESPAN
# =========================================================

@asynccontextmanager
async def lifespan(app: FastAPI):
    try:
        initialize_database()
    except Exception:
        logger.exception("Falha ao inicializar banco de dados.")
        raise

    yield

    global monitor_running, monitor_task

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
# PAINEL WEB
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

table {
    width: 100%;
    border-collapse: collapse;
}

td, th {
    padding: 9px 5px;
    border-bottom: 1px solid #334155;
    text-align: left;
}

.good { color: #4ade80; }
.bad { color: #f87171; }
</style>
</head>

<body>
<div class="container">

<h1>AutoTrader IA</h1>
<p>Kraken Spot | USD | Simulação</p>

<div class="card">
    <h3>Status do robô</h3>
    <div id="status">Carregando...</div>

    <button class="start" onclick="startBot()">INICIAR</button>
    <button class="stop" onclick="stopBot()">PARAR</button>
    <button class="scan" onclick="scan()">ANALISAR AGORA</button>
</div>

<div class="card">
    <h3>Carteira simulada</h3>
    <p>Saldo disponível: <span class="value" id="cash">--</span></p>
    <p>Patrimônio líquido: <span class="value" id="equity">--</span></p>
    <p>Resultado: <span id="profit">--</span></p>
    <small id="valuation"></small>
</div>

<div class="card">
    <h3>Mercados</h3>
    <div id="markets">Carregando...</div>
</div>

<div class="card">
    <h3>Posições abertas</h3>
    <div id="positions">Carregando...</div>
</div>

<div class="card">
    <h3>Histórico recente</h3>
    <div id="history">Carregando...</div>
</div>

<div class="card">
    <small>
        Versão 4.4.3 — Operações exclusivamente simuladas.
        Nenhuma ordem real é enviada à Kraken.
    </small>
</div>

</div>

<script>
async function api(path, method = "GET") {
    const response = await fetch(path, {method});
    const data = await response.json();

    if (!response.ok) {
        throw new Error(data.detail || "Erro na solicitação");
    }

    return data;
}

function money(value) {
    return Number(value || 0).toFixed(4) + " USD";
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
            ? "Avaliação atualizada."
            : "Atenção: avaliação incompleta. " +
              (simulation.valuation_errors || []).join("; ");

        const positions = simulation.positions || [];

        document.getElementById("positions").innerHTML =
            positions.length
            ? positions.map(p =>
                `<p>${p.symbol} — ${Number(p.quantity).toFixed(8)}
                | Entrada: ${money(p.cost_usd)}</p>`
              ).join("")
            : "Nenhuma posição aberta.";

        const markets = await api("/api/markets");

        document.getElementById("markets").innerHTML =
            markets.map(m =>
                `<p>${m.symbol} — ${m.signal || "AGUARDANDO"}
                | Preço: ${Number(m.price || 0).toFixed(4)}
                | RSI: ${Number(m.rsi || 0).toFixed(2)}</p>`
            ).join("");

        const history = await api("/api/history");

        document.getElementById("history").innerHTML =
            history.trades.map(t =>
                `<p>${t.symbol} — ${t.side}
                | ${money(t.net_usd)}
                | ${t.reason || ""}</p>`
            ).join("") || "Nenhuma operação registrada.";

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
# ROTAS PRINCIPAIS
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
        "database": "connected" if wallet else "connected_wallet_missing",
        "time": iso_now(),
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
        "allocation_per_asset_percent": ALLOCATION_PER_ASSET * 100,
        "stop_loss_cooldown_minutes": COOLDOWN_MINUTES,
        "last_scan": last_scan,
    }


@app.get("/api/markets")
def markets():
    if last_scan_result:
        return last_scan_result

    results = []

    for asset in ASSETS:
        try:
            results.append(analyze_market(asset))
        except Exception as exc:
            results.append({
                "asset": asset,
                "symbol": get_symbol(asset),
                "signal": "ERRO",
                "error": str(exc),
            })

    return results


@app.post("/api/scan")
async def scan():
    results = await asyncio.to_thread(scan_markets)

    return {
        "status": "success",
        "count": len(results),
        "results": results,
        "time": last_scan,
    }


@app.post("/api/start")
async def start():
    global monitor_running, monitor_task

    if monitor_running:
        return {"status": "already_running"}

    monitor_running = True

    monitor_task = asyncio.create_task(monitor_loop())

    return {
        "status": "started",
        "orders_enabled": ORDERS_ENABLED,
        "simulation_enabled": True,
    }


@app.post("/api/stop")
async def stop():
    global monitor_running

    monitor_running = False

    return {"status": "stopping"}


# =========================================================
# SIMULAÇÃO E PATRIMÔNIO
# =========================================================

@app.get("/api/simulation")
def simulation():
    wallet = wallet_row()

    if not wallet:
        raise HTTPException(
            status_code=503,
            detail="Carteira não inicializada."
        )

    cash_usd = as_float(wallet["cash_usd"])
    initial = as_float(wallet["initial_capital_usd"])

    positions = get_positions()

    gross_total = 0.0
    fee_total = 0.0
    valuation_errors = []
    position_results = []

    for position in positions:
        symbol = position["symbol"]
        quantity = as_float(position["quantity"])

        try:
            ticker = exchange.fetch_ticker(symbol)
            price = as_float(ticker.get("last"))

            if price <= 0:
                raise RuntimeError("Preço de mercado inválido.")

            gross = quantity * price
            estimated_fee = gross * FEE_PERCENT

            gross_total += gross
            fee_total += estimated_fee

            position_results.append({
                "symbol": symbol,
                "quantity": quantity,
                "entry_price": as_float(position["entry_price"]),
                "cost_usd": as_float(position["cost_usd"]),
                "current_price": price,
                "gross_usd": gross,
                "estimated_sell_fee_usd": estimated_fee,
                "net_usd": gross - estimated_fee,
            })

        except Exception as exc:
            valuation_errors.append(f"{symbol}: {str(exc)}")

            position_results.append({
                "symbol": symbol,
                "quantity": quantity,
                "cost_usd": as_float(position["cost_usd"]),
                "valuation_error": str(exc),
            })

    valuation_complete = len(valuation_errors) == 0

    # Não apresenta patrimônio parcial como se fosse total.
    if valuation_complete:
        equity = cash_usd + gross_total - fee_total
        profit = equity - initial
    else:
        equity = None
        profit = None

    return {
        "currency": QUOTE,
        "initial_capital_brl": as_float(
            wallet["initial_capital_brl"]
        ),
        "usd_brl_rate_at_start": as_float(
            wallet["usd_brl_rate_at_start"]
        ),
        "initial_capital_usd": initial,
        "cash_usd": cash_usd,
        "gross_positions_usd": gross_total,
        "estimated_sell_fees_usd": fee_total,
        "equity_usd": equity,
        "profit_usd": profit,
        "profit_percent": (
            (profit / initial) * 100
            if valuation_complete and initial > 0
            else None
        ),
        "valuation_complete": valuation_complete,
        "valuation_errors": valuation_errors,
        "positions": position_results,
        "time": iso_now(),
    }


# =========================================================
# HISTÓRICO
# =========================================================

@app.get("/api/history")
def history():
    trades = db_execute("""
        SELECT *
        FROM trades
        ORDER BY created_at DESC
        LIMIT 100
    """, fetch="all")

    positions = get_positions()

    return jsonable_encoder({
        "trades": trades,
        "positions": positions,
    })


# =========================================================
# BACKUP
# =========================================================

@app.get("/api/backup")
def backup(x_app_token: Optional[str] = Header(default=None)):
    require_token(x_app_token)

    wallet = wallet_row()

    positions = db_execute(
        "SELECT * FROM positions ORDER BY id",
        fetch="all"
    )

    trades = db_execute(
        "SELECT * FROM trades ORDER BY id",
        fetch="all"
    )

    cooldowns = db_execute(
        "SELECT * FROM cooldowns ORDER BY symbol",
        fetch="all"
    )

    data = {
        "app": APP_NAME,
        "version": APP_VERSION,
        "wallet": wallet,
        "positions": positions,
        "trades": trades,
        "cooldowns": cooldowns,
        "backup_time": iso_now(),
    }

    return JSONResponse(
        content=jsonable_encoder(data),
        headers={
            "Content-Disposition": "attachment; filename=autotrader-backup.json"
        }
    )


# =========================================================
# RESET MANUAL PROTEGIDO
# NÃO USAR PARA ESTA ATUALIZAÇÃO
# =========================================================

@app.post("/api/reset-simulation")
def reset_simulation(
    x_app_token: Optional[str] = Header(default=None)
):
    require_token(x_app_token)

    raise HTTPException(
        status_code=403,
        detail=(
            "Reset desativado nesta versão para proteger "
            "a carteira e o histórico existentes."
        )
    )


# =========================================================
# CONSULTA DE CONTA KRAKEN - SOMENTE LEITURA
# =========================================================

@app.get("/api/account")
def account(
    x_app_token: Optional[str] = Header(default=None)
):
    require_token(x_app_token)

    if not KRAKEN_API_KEY or not KRAKEN_API_SECRET:
        raise HTTPException(
            status_code=503,
            detail="Credenciais Kraken não configuradas."
        )

    private_exchange = ccxt.kraken({
        "apiKey": KRAKEN_API_KEY,
        "secret": KRAKEN_API_SECRET,
        "enableRateLimit": True,
        "timeout": 20000,
    })

    try:
        balance = private_exchange.fetch_balance()

        return {
            "exchange": "Kraken",
            "mode": "read_only",
            "orders_enabled": False,
            "balances": balance.get("total", {}),
            "time": iso_now(),
        }

    except Exception as exc:
        logger.exception("Erro ao consultar conta Kraken.")

        raise HTTPException(
            status_code=502,
            detail=f"Falha ao consultar Kraken: {str(exc)}"
        )


# =========================================================
# ORDENS REAIS BLOQUEADAS
# =========================================================

@app.post("/api/order")
def order():
    raise HTTPException(
        status_code=403,
        detail="Ordens reais estão desativadas nesta versão."
    )
