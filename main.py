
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

# =========================================================
# AUTOTRADER IA v4.4.2
# KRAKEN SPOT — USD — SIMULAÇÃO
# =========================================================

APP_NAME = "AutoTrader IA"
APP_VERSION = "4.4.2"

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

ORDERS_ENABLED = False

logging.basicConfig(level=logging.INFO)
log = logging.getLogger(APP_NAME)

DATABASE_URL = os.getenv("DATABASE_URL")
APP_TOKEN = os.getenv("APP_TOKEN", "")

exchange = ccxt.kraken({
    "enableRateLimit": True,
    "timeout": 20000
})

pool = None
monitor_task = None
running = False

scan_lock = asyncio.Lock()
last_scan = None
last_scan_results = []


# =========================================================
# BANCO DE DADOS
# =========================================================

class QueryResult:

    def __init__(self, rows=None, rowcount=0):
        self.rows = rows or []
        self.rowcount = rowcount

    def fetchone(self):
        return self.rows[0] if self.rows else None

    def fetchall(self):
        return self.rows


def db_execute(query, params=(), fetch="none"):

    if pool is None:
        raise RuntimeError("Banco não inicializado.")

    query = query.replace("?", "%s")

    with pool.connection() as conn:
        with conn.cursor() as cur:

            cur.execute(query, params)

            if fetch == "all":
                rows = cur.fetchall()

            elif fetch == "one":
                row = cur.fetchone()
                rows = [row] if row else []

            else:
                rows = []

            return QueryResult(rows, cur.rowcount)


def db_transaction():

    if pool is None:
        raise RuntimeError("Banco não inicializado.")

    return pool.connection()


# =========================================================
# COTAÇÃO USD / BRL
# =========================================================

def valid_positive_rate(value):

    rate = float(value)

    if not 0 < rate < 100000:
        raise ValueError("Cotação USD/BRL inválida.")

    return rate


def get_usd_brl():

    configured = os.getenv("USD_BRL_RATE", "").strip()

    if configured:

        try:
            return valid_positive_rate(
                configured.replace(",", ".")
            )

        except (TypeError, ValueError):

            log.warning(
                "USD_BRL_RATE inválida. Consultando fontes externas."
            )

    sources = [
        "https://open.er-api.com/v6/latest/USD",
        "https://api.frankfurter.app/latest?from=USD&to=BRL"
    ]

    errors = []

    for url in sources:

        try:

            request = urllib.request.Request(
                url,
                headers={
                    "User-Agent": f"{APP_NAME}/{APP_VERSION}"
                }
            )

            with urllib.request.urlopen(
                request,
                timeout=12
            ) as response:

                payload = json.loads(
                    response.read().decode("utf-8")
                )

            rate = valid_positive_rate(
                payload["rates"]["BRL"]
            )

            log.info(
                "Cotação USD/BRL obtida: %.4f",
                rate
            )

            return rate

        except Exception as exc:

            errors.append(str(exc))

            log.warning(
                "Falha na fonte de cotação: %s",
                exc
            )

    raise RuntimeError(
        "Não foi possível obter USD/BRL: "
        + " | ".join(errors)
    )


# =========================================================
# INICIALIZAÇÃO DO POSTGRESQL
# =========================================================

def initialize_database():

    global pool

    if not DATABASE_URL:

        raise RuntimeError(
            "Configure DATABASE_URL no Render."
        )

    pool = ConnectionPool(
        conninfo=DATABASE_URL,
        min_size=1,
        max_size=5,
        timeout=25,
        open=True,
        kwargs={
            "connect_timeout": 20,
            "application_name": "AutoTraderIA",
            "row_factory": dict_row
        }
    )

    with pool.connection() as conn:

        with conn.cursor() as cur:

            cur.execute("SELECT 1 AS connected")

            if cur.fetchone()["connected"] != 1:
                raise RuntimeError("Falha no PostgreSQL.")

            cur.execute("""
                CREATE TABLE IF NOT EXISTS wallet (
                    id INTEGER PRIMARY KEY,
                    currency TEXT NOT NULL DEFAULT 'USD',
                    initial_capital_brl DOUBLE PRECISION NOT NULL,
                    usd_brl_rate_at_start DOUBLE PRECISION NOT NULL,
                    initial_capital_usd DOUBLE PRECISION NOT NULL,
                    cash_usd DOUBLE PRECISION NOT NULL,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                )
            """)

            cur.execute("""
                CREATE TABLE IF NOT EXISTS positions (
                    id BIGSERIAL PRIMARY KEY,
                    symbol TEXT NOT NULL UNIQUE,
                    quantity DOUBLE PRECISION NOT NULL,
                    entry_price DOUBLE PRECISION NOT NULL,
                    cost_usd DOUBLE PRECISION NOT NULL,
                    opened_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                )
            """)

            cur.execute("""
                CREATE TABLE IF NOT EXISTS trades (
                    id BIGSERIAL PRIMARY KEY,
                    symbol TEXT NOT NULL,
                    side TEXT NOT NULL,
                    quantity DOUBLE PRECISION NOT NULL,
                    price DOUBLE PRECISION NOT NULL,
                    gross_usd DOUBLE PRECISION NOT NULL,
                    fee_usd DOUBLE PRECISION NOT NULL,
                    net_usd DOUBLE PRECISION NOT NULL,
                    reason TEXT,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                )
            """)

            cur.execute("""
                CREATE TABLE IF NOT EXISTS cooldowns (
                    symbol TEXT PRIMARY KEY,
                    until_at TIMESTAMPTZ NOT NULL
                )
            """)

        conn.commit()

    existing = db_execute(
        "SELECT * FROM wallet WHERE id=1",
        fetch="one"
    ).fetchone()

    if existing:

        log.info("Carteira existente preservada no Neon.")

        return

    fx = get_usd_brl()

    initial_usd = INITIAL_CAPITAL_BRL / fx

    with pool.connection() as conn:

        with conn.cursor() as cur:

            cur.execute("""
                INSERT INTO wallet (
                    id,
                    currency,
                    initial_capital_brl,
                    usd_brl_rate_at_start,
                    initial_capital_usd,
                    cash_usd
                )
                VALUES (1, 'USD', %s, %s, %s, %s)
                ON CONFLICT (id) DO NOTHING
            """, (
                INITIAL_CAPITAL_BRL,
                fx,
                initial_usd,
                initial_usd
            ))

        conn.commit()

    log.info(
        "Carteira inicial criada: R$ %.2f / USD %.4f",
        INITIAL_CAPITAL_BRL,
        initial_usd
    )


# =========================================================
# CARTEIRA
# =========================================================

def wallet_row():

    row = db_execute(
        "SELECT * FROM wallet WHERE id=1",
        fetch="one"
    ).fetchone()

    if not row:

        raise HTTPException(
            status_code=503,
            detail="Carteira não inicializada."
        )

    return row


def get_positions():

    return db_execute(
        "SELECT * FROM positions ORDER BY symbol",
        fetch="all"
    ).fetchall()


def require_token(token):

    if APP_TOKEN and token != APP_TOKEN:

        raise HTTPException(
            status_code=401,
            detail="Token inválido."
        )


# =========================================================
# INDICADORES
# =========================================================

def get_ohlcv(symbol):

    candles = exchange.fetch_ohlcv(
        symbol,
        timeframe=TIMEFRAME,
        limit=230
    )

    if len(candles) < 205:

        raise RuntimeError(
            "Histórico insuficiente para EMA200."
        )

    # Ignora a vela ainda incompleta.
    return candles[:-1]


def ema(values, period):

    if len(values) < period:
        return None

    alpha = 2 / (period + 1)

    result = sum(values[:period]) / period

    for value in values[period:]:

        result = (
            value * alpha
            + result * (1 - alpha)
        )

    return result


def rsi(values, period=14):

    if len(values) <= period:
        return None

    changes = [
        values[i] - values[i - 1]
        for i in range(1, len(values))
    ]

    recent = changes[-period:]

    avg_gain = sum(
        max(x, 0) for x in recent
    ) / period

    avg_loss = sum(
        abs(min(x, 0)) for x in recent
    ) / period

    if avg_loss == 0:
        return 100.0

    rs = avg_gain / avg_loss

    return 100 - (100 / (1 + rs))


# =========================================================
# ANÁLISE DOS MERCADOS
# =========================================================

def analyze_market(asset):

    symbol = f"{asset}/{QUOTE}"

    candles = get_ohlcv(symbol)

    closes = [
        float(candle[4])
        for candle in candles
    ]

    price = closes[-1]

    e9 = ema(closes, 9)
    e21 = ema(closes, 21)
    e200 = ema(closes, 200)

    rsi14 = rsi(closes, 14)

    signal = "NEUTRO"
    reason = "Sem confirmação suficiente."

    if (
        e9 is not None
        and e21 is not None
        and e200 is not None
        and rsi14 is not None
    ):

        if (
            e9 > e21
            and price > e200
            and 50 <= rsi14 <= 68
        ):

            signal = "COMPRA"

            reason = (
                "EMA9 acima da EMA21, preço acima "
                "da EMA200 e RSI favorável."
            )

        elif (
            e9 < e21
            or price < e200
            or rsi14 >= 72
        ):

            signal = "VENDA"

            reason = (
                "Perda de força ou condição de saída."
            )

    return {
        "symbol": symbol,
        "signal": signal,
        "price": price,
        "ema9": e9,
        "ema21": e21,
        "ema200": e200,
        "rsi14": rsi14,
        "reason": reason
    }


# =========================================================
# REGISTRO DE OPERAÇÕES
# =========================================================

def log_trade(
    conn,
    symbol,
    side,
    quantity,
    price,
    gross,
    fee,
    net,
    reason
):

    with conn.cursor() as cur:

        cur.execute("""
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
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s)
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
# MOTOR DE SIMULAÇÃO
# =========================================================

def process_signal(result):

    symbol = result["symbol"]
    signal = result["signal"]
    price = result["price"]

    wallet = wallet_row()
    positions = get_positions()

    position = next(
        (
            p for p in positions
            if p["symbol"] == symbol
        ),
        None
    )

    with db_transaction() as conn:

        with conn.cursor() as cur:

            if position:

                change = (
                    price - position["entry_price"]
                ) / position["entry_price"]

                close_reason = None

                if change <= -STOP_LOSS_PERCENT:

                    close_reason = "STOP_LOSS"

                elif change >= TAKE_PROFIT_PERCENT:

                    close_reason = "TAKE_PROFIT"

                elif signal == "VENDA":

                    close_reason = "SINAL_VENDA"

                if close_reason:

                    gross = position["quantity"] * price

                    fee = gross * FEE_PERCENT

                    net = gross - fee

                    cur.execute("""
                        UPDATE wallet
                        SET cash_usd = cash_usd + %s
                        WHERE id=1
                    """, (net,))

                    cur.execute("""
                        DELETE FROM positions
                        WHERE symbol=%s
                    """, (symbol,))

                    log_trade(
                        conn,
                        symbol,
                        "SELL",
                        position["quantity"],
                        price,
                        gross,
                        fee,
                        net,
                        close_reason
                    )

                    if close_reason == "STOP_LOSS":

                        cur.execute("""
                            INSERT INTO cooldowns (
                                symbol,
                                until_at
                            )
                            VALUES (%s,%s)
                            ON CONFLICT(symbol)
                            DO UPDATE SET until_at=EXCLUDED.until_at
                        """, (
                            symbol,
                            datetime.now(timezone.utc)
                            + timedelta(minutes=COOLDOWN_MINUTES)
                        ))

            elif signal == "COMPRA":

                cur.execute("""
                    SELECT until_at
                    FROM cooldowns
                    WHERE symbol=%s
                """, (symbol,))

                cooldown = cur.fetchone()

                if (
                    cooldown
                    and cooldown["until_at"]
                    > datetime.now(timezone.utc)
                ):

                    conn.commit()
                    return

                cur.execute("""
                    SELECT cash_usd
                    FROM wallet
                    WHERE id=1
                """)

                cash = cur.fetchone()["cash_usd"]

                cap = (
                    wallet["initial_capital_usd"]
                    * ALLOCATION_PER_ASSET
                )

                reserve = (
                    wallet["initial_capital_usd"]
                    * RESERVE_PERCENT
                )

                available = cash - reserve

                spend = min(cap, available)

                if spend > 0:

                    fee = spend * FEE_PERCENT

                    quantity = (spend - fee) / price

                    cur.execute("""
                        INSERT INTO positions (
                            symbol,
                            quantity,
                            entry_price,
                            cost_usd
                        )
                        VALUES (%s,%s,%s,%s)
                        ON CONFLICT(symbol) DO NOTHING
                    """, (
                        symbol,
                        quantity,
                        price,
                        spend
                    ))

                    if cur.rowcount:

                        cur.execute("""
                            UPDATE wallet
                            SET cash_usd = cash_usd - %s
                            WHERE id=1
                        """, (spend,))

                        log_trade(
                            conn,
                            symbol,
                            "BUY",
                            quantity,
                            price,
                            spend,
                            fee,
                            quantity * price,
                            "SINAL_COMPRA"
                        )

        conn.commit()


# =========================================================
# MONITORAMENTO
# =========================================================

async def scan_markets():

    global last_scan
    global last_scan_results

    async with scan_lock:

        results = []

        for asset in ASSETS:

            try:

                result = await asyncio.to_thread(
                    analyze_market,
                    asset
                )

                results.append(result)

                await asyncio.to_thread(
                    process_signal,
                    result
                )

            except Exception as exc:

                log.exception(
                    "Falha ao analisar %s",
                    asset
                )

                results.append({
                    "symbol": f"{asset}/USD",
                    "signal": "ERROR",
                    "reason": str(exc)
                })

        last_scan = datetime.now(
            timezone.utc
        ).isoformat()

        last_scan_results = results

        return results


async def monitor_loop():

    global running

    while running:

        try:

            await scan_markets()

        except Exception:

            log.exception(
                "Erro no monitoramento."
            )

        await asyncio.sleep(
            SCAN_INTERVAL_SECONDS
        )


# =========================================================
# FASTAPI
# =========================================================

@asynccontextmanager
async def lifespan(app):

    global pool
    global running
    global monitor_task

    try:

        await asyncio.to_thread(
            initialize_database
        )

        log.info(
            "Banco Neon conectado e validado."
        )

    except Exception:

        log.exception(
            "Falha ao inicializar banco/carteira."
        )

    yield

    running = False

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
# PÁGINA PRINCIPAL
# =========================================================

@app.get("/", response_class=HTMLResponse)
async def home():

    return HTMLResponse(HTML_PAGE)


# =========================================================
# HEALTH
# =========================================================

@app.get("/api/health")
async def health():

    connected = False

    try:

        connected = await asyncio.to_thread(
            lambda: (
                db_execute(
                    "SELECT 1 AS connected",
                    fetch="one"
                ).fetchone()["connected"] == 1
            )
        )

    except Exception:

        pass

    return {
        "status": "online",
        "app": APP_NAME,
        "version": APP_VERSION,
        "exchange": "kraken",
        "quote_currency": QUOTE,
        "database": (
            "connected"
            if connected
            else "disconnected"
        ),
        "time": datetime.now(
            timezone.utc
        ).isoformat()
    }


# =========================================================
# STATUS
# =========================================================

@app.get("/api/status")
async def status():

    return {
        "app": APP_NAME,
        "version": APP_VERSION,
        "exchange": "Kraken",
        "market_type": "Spot",
        "quote_currency": QUOTE,
        "assets": ASSETS,
        "timeframe": TIMEFRAME,
        "running": running,
        "orders_enabled": ORDERS_ENABLED,
        "simulation_enabled": True,
        "reserve_percent": RESERVE_PERCENT * 100,
        "allocation_per_asset_percent": (
            ALLOCATION_PER_ASSET * 100
        ),
        "stop_loss_cooldown_minutes": COOLDOWN_MINUTES,
        "last_scan": last_scan
    }


# =========================================================
# MERCADOS
# =========================================================

@app.get("/api/markets")
async def markets():

    return {
        "results": last_scan_results,
        "last_scan": last_scan
    }


@app.get("/api/scan")
async def scan():

    return {
        "results": await scan_markets(),
        "last_scan": last_scan
    }


# =========================================================
# INICIAR
# =========================================================

@app.post("/api/start")
async def start():

    global running
    global monitor_task

    wallet_row()

    if not running:

        running = True

        monitor_task = asyncio.create_task(
            monitor_loop()
        )

    return {
        "running": running,
        "message": "Monitoramento de simulação iniciado."
    }


# =========================================================
# PARAR
# =========================================================

@app.post("/api/stop")
async def stop():

    global running
    global monitor_task

    running = False

    if monitor_task and not monitor_task.done():

        monitor_task.cancel()

    return {
        "running": False,
        "message": "Monitoramento interrompido."
    }


# =========================================================
# CARTEIRA E RESULTADO
# =========================================================

@app.get("/api/simulation")
async def simulation():

    wallet = wallet_row()

    positions = get_positions()

    gross_total = 0.0
    fee_total = 0.0

    details = []

    for position in positions:

        try:

            ticker = await asyncio.to_thread(
                exchange.fetch_ticker,
                position["symbol"]
            )

            price = float(ticker["last"])

            gross = position["quantity"] * price

            fee = gross * FEE_PERCENT

            gross_total += gross
            fee_total += fee

            details.append({
                **position,
                "current_price": price,
                "gross_value_usd": gross,
                "estimated_sell_fee_usd": fee,
                "net_value_usd": gross - fee,
                "pnl_usd": (
                    gross
                    - fee
                    - position["cost_usd"]
                )
            })

        except Exception as exc:

            details.append({
                **position,
                "valuation_error": str(exc)
            })

    equity = (
        wallet["cash_usd"]
        + gross_total
        - fee_total
    )

    initial = wallet["initial_capital_usd"]

    return {
        "currency": "USD",
        "initial_capital_brl": wallet["initial_capital_brl"],
        "usd_brl_rate_at_start": wallet["usd_brl_rate_at_start"],
        "initial_capital_usd": initial,
        "cash_usd": wallet["cash_usd"],
        "positions": details,
        "gross_positions_value_usd": gross_total,
        "estimated_sell_fees_usd": fee_total,
        "net_liquidation_value_usd": (
            gross_total - fee_total
        ),
        "net_equity_usd": equity,
        "pnl_usd": equity - initial,
        "pnl_percent": (
            ((equity / initial) - 1) * 100
            if initial else 0
        )
    }


# =========================================================
# HISTÓRICO
# =========================================================

@app.get("/api/history")
async def history(limit: int = 100):

    limit = max(1, min(limit, 500))

    rows = db_execute(
        "SELECT * FROM trades ORDER BY created_at DESC LIMIT %s",
        (limit,),
        "all"
    ).fetchall()

    return {
        "trades": rows
    }


# =========================================================
# BACKUP
# =========================================================

@app.get("/api/backup")
async def backup():

    return JSONResponse(
        {
            "wallet": wallet_row(),
            "positions": get_positions(),
            "trades": db_execute(
                "SELECT * FROM trades ORDER BY created_at",
                fetch="all"
            ).fetchall(),
            "cooldowns": db_execute(
                "SELECT * FROM cooldowns",
                fetch="all"
            ).fetchall()
        },
        headers={
            "Content-Disposition":
            "attachment; filename=autotrader-backup.json"
        }
    )


# =========================================================
# RESET PROTEGIDO
# =========================================================

@app.post("/api/reset-simulation")
async def reset_simulation(
    x_app_token: Optional[str] = Header(default=None)
):

    require_token(x_app_token)

    fx = await asyncio.to_thread(
        get_usd_brl
    )

    initial_usd = INITIAL_CAPITAL_BRL / fx

    with db_transaction() as conn:

        with conn.cursor() as cur:

            cur.execute("DELETE FROM positions")
            cur.execute("DELETE FROM trades")
            cur.execute("DELETE FROM cooldowns")

            cur.execute("""
                UPDATE wallet
                SET initial_capital_brl=%s,
                    usd_brl_rate_at_start=%s,
                    initial_capital_usd=%s,
                    cash_usd=%s
                WHERE id=1
            """, (
                INITIAL_CAPITAL_BRL,
                fx,
                initial_usd,
                initial_usd
            ))

        conn.commit()

    return {
        "message": "Simulação reiniciada.",
        "initial_capital_usd": initial_usd
    }


# =========================================================
# CONSULTA READ-ONLY DA CONTA KRAKEN
# =========================================================

@app.get("/api/account")
async def account(
    x_app_token: Optional[str] = Header(default=None)
):

    require_token(x_app_token)

    api_key = os.getenv("KRAKEN_API_KEY")
    secret = os.getenv("KRAKEN_API_SECRET")

    if not api_key or not secret:

        raise HTTPException(
            status_code=400,
            detail="Configure KRAKEN_API_KEY e KRAKEN_API_SECRET."
        )

    private_exchange = ccxt.kraken({
        "apiKey": api_key,
        "secret": secret,
        "enableRateLimit": True
    })

    try:

        balance = await asyncio.to_thread(
            private_exchange.fetch_balance
        )

        return {
            "mode": "read_only",
            "balances": balance.get("free", {})
        }

    except Exception as exc:

        raise HTTPException(
            status_code=502,
            detail=str(exc)
        )


# =========================================================
# ORDENS REAIS BLOQUEADAS
# =========================================================

@app.post("/api/order")
async def order_blocked():

    raise HTTPException(
        status_code=403,
        detail=(
            "Ordens reais desativadas nesta versão. "
            "O robô opera somente em simulação."
        )
    )


# =========================================================
# INTERFACE WEB
# =========================================================

HTML_PAGE = r"""
<!doctype html>
<html lang="pt-BR">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<meta name="theme-color" content="#101827">
<title>AutoTrader IA</title>

<style>
*{box-sizing:border-box}
body{
    margin:0;
    background:#0b1220;
    color:#e8eef8;
    font:15px Arial,sans-serif
}
main{
    max-width:850px;
    margin:auto;
    padding:18px
}
.card{
    background:#141f31;
    border:1px solid #26364d;
    border-radius:14px;
    padding:16px;
    margin:12px 0
}
h1{font-size:25px;margin:5px 0}
h2{font-size:17px;margin:0 0 12px}
.muted{color:#9fb0c7}
button{
    border:0;
    border-radius:9px;
    padding:12px 16px;
    margin:5px 5px 5px 0;
    font-weight:bold;
    background:#2563eb;
    color:white
}
.stop{background:#b42332}
.secondary{background:#334155}
.metric{
    display:grid;
    grid-template-columns:repeat(2,1fr);
    gap:10px
}
.metric div{
    background:#0d1727;
    padding:12px;
    border-radius:9px
}
.value{
    font-size:20px;
    font-weight:bold;
    margin-top:5px
}
pre{
    white-space:pre-wrap;
    word-break:break-word;
    color:#cbd5e1
}
</style>
</head>

<body>
<main>

<h1>
AutoTrader IA
<span class="muted">v4.4.2</span>
</h1>

<p class="muted">
Kraken Spot · USD · Simulação · BTC / ETH / ADA / SOL
</p>

<div class="card">
<h2>Controle</h2>

<button onclick="post('/api/start')">
Iniciar robô
</button>

<button class="stop" onclick="post('/api/stop')">
Parar robô
</button>

<button class="secondary" onclick="getData()">
Atualizar painel
</button>

<button class="secondary" onclick="scan()">
Analisar mercados
</button>

<p id="status" class="muted">
Carregando...
</p>
</div>

<div class="card">
<h2>Carteira simulada</h2>
<div id="wallet" class="metric"></div>
</div>

<div class="card">
<h2>Análise dos mercados</h2>
<pre id="markets">Aguardando análise...</pre>
</div>

<div class="card">
<h2>Últimas operações</h2>
<pre id="history">Carregando...</pre>
</div>

<p class="muted">
Ordens reais bloqueadas nesta versão.
Valores de mercado e taxas são estimativas.
</p>

</main>

<script>

async function api(url,opts={}){

    const response = await fetch(url,opts);
    const data = await response.json();

    if(!response.ok){
        throw Error(data.detail || JSON.stringify(data));
    }

    return data;
}

async function post(url){

    try{

        const data = await api(url,{method:'POST'});

        document.getElementById('status').textContent =
            data.message || 'Comando executado';

        getData();

    }catch(error){

        alert(error.message);
    }
}

async function scan(){

    try{

        const data = await api('/api/scan');

        document.getElementById('markets').textContent =
            JSON.stringify(data.results,null,2);

        getData();

    }catch(error){

        alert(error.message);
    }
}

async function getData(){

    try{

        const [status,wallet,history,markets] =
            await Promise.all([
                api('/api/status'),
                api('/api/simulation'),
                api('/api/history'),
                api('/api/markets')
            ]);

        document.getElementById('status').textContent =
            `Robô: ${status.running?'ATIVO':'PARADO'} · `+
            `Ordens reais: BLOQUEADAS · `+
            `Última análise: ${status.last_scan||'—'}`;

        document.getElementById('wallet').innerHTML = [

            [
                'Saldo disponível',
                `$ ${Number(wallet.cash_usd).toFixed(4)}`
            ],

            [
                'Patrimônio líquido',
                `$ ${Number(wallet.net_equity_usd).toFixed(4)}`
            ],

            [
                'Resultado',
                `$ ${Number(wallet.pnl_usd).toFixed(4)}`
            ],

            [
                'Rentabilidade',
                `${Number(wallet.pnl_percent).toFixed(2)}%`
            ]

        ].map(item => `
            <div>
                <span class="muted">${item[0]}</span>
                <div class="value">${item[1]}</div>
            </div>
        `).join('');

        document.getElementById('markets').textContent =
            JSON.stringify(markets.results,null,2);

        document.getElementById('history').textContent =
            JSON.stringify(history.trades.slice(0,20),null,2);

    }catch(error){

        document.getElementById('status').textContent =
            'Erro: '+error.message;
    }
}

getData();

setInterval(getData,30000);

</script>
</body>
</html>
"""
