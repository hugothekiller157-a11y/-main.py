
import os
import json
import asyncio
import urllib.request
from datetime import datetime, timezone, timedelta
from contextlib import asynccontextmanager

import ccxt
import psycopg
from psycopg.rows import dict_row
from fastapi import FastAPI, Header, HTTPException
from fastapi.responses import HTMLResponse, JSONResponse

# =========================================================
# AUTOTRADER IA v4.4.0 — KRAKEN SPOT SIMULADOR + NEON
# =========================================================

APP_VERSION = "4.4.0"
QUOTE = "USD"
TIMEFRAME = "15m"
ASSETS = ["BTC", "ETH", "ADA", "SOL"]

INITIAL_CAPITAL_BRL = 100.00

# Proteção de capital
RESERVE_PERCENT = 0.10
ALLOCATION_PER_ASSET = 0.225

STOP_LOSS_PERCENT = 0.02
TAKE_PROFIT_PERCENT = 0.04

FEE_PERCENT = float(os.getenv("FEE_PERCENT", "0.0026"))

STOP_LOSS_COOLDOWN_MINUTES = 45
SCAN_INTERVAL = 60
MIN_ORDER_USD = 1.00

# Ordens reais permanecem bloqueadas.
ORDERS_ENABLED = False

API_KEY = os.getenv("KRAKEN_API_KEY", "")
API_SECRET = os.getenv("KRAKEN_API_SECRET", "")
ACCESS_TOKEN = os.getenv("AUTOTRADER_ACCESS_TOKEN", "")

DATABASE_URL = os.getenv("DATABASE_URL", "").strip()

if not 0 <= FEE_PERCENT < 0.1:
    raise ValueError("FEE_PERCENT inválido.")

exchange = ccxt.kraken({
    "enableRateLimit": True,
    "timeout": 20000
})

running = False
monitor_task = None
last_scan = None
last_results = []
db = None
simulation_lock = asyncio.Lock()


def now():
    return datetime.now(timezone.utc).isoformat()


# =========================================================
# BANCO DE DADOS POSTGRESQL — NEON
# =========================================================

class Database:
    """
    Adaptador simples para manter compatibilidade com as
    consultas SQL utilizadas na versão anterior do projeto.
    """

    def __init__(self, database_url):
        self.database_url = database_url
        self.connection = None

    def connect(self):
        if self.connection is not None:
            try:
                if not self.connection.closed:
                    return
            except Exception:
                pass

        self.connection = psycopg.connect(
            self.database_url,
            row_factory=dict_row,
            connect_timeout=20
        )

    def execute(self, sql, params=()):
        self.connect()

        sql = sql.replace("?", "%s")

        # Compatibilidade com a instrução SQLite anterior.
        if "INSERT OR REPLACE INTO cooldowns" in sql:
            sql = """
                INSERT INTO cooldowns
                (asset, until_at, reason)
                VALUES (%s, %s, %s)
                ON CONFLICT (asset)
                DO UPDATE SET
                    until_at = EXCLUDED.until_at,
                    reason = EXCLUDED.reason
            """

        try:
            return self.connection.execute(sql, params)

        except psycopg.OperationalError:
            # Tenta restabelecer a conexão se o Neon
            # tiver encerrado uma conexão inativa.
            try:
                self.connection.close()
            except Exception:
                pass

            self.connection = None
            self.connect()

            return self.connection.execute(sql, params)

    def commit(self):
        self.connect()
        self.connection.commit()

    def close(self):
        if self.connection is not None:
            try:
                self.connection.close()
            except Exception:
                pass

            self.connection = None


def connect_db():
    global db

    if not DATABASE_URL:
        raise RuntimeError(
            "DATABASE_URL não configurada no Render."
        )

    db = Database(DATABASE_URL)
    db.connect()

    db.execute("""
        CREATE TABLE IF NOT EXISTS wallet (
            id INTEGER PRIMARY KEY CHECK(id=1),
            cash DOUBLE PRECISION NOT NULL,
            initial_usd DOUBLE PRECISION NOT NULL,
            initial_brl DOUBLE PRECISION NOT NULL,
            fx DOUBLE PRECISION NOT NULL
        )
    """)

    db.execute("""
        CREATE TABLE IF NOT EXISTS positions (
            asset TEXT PRIMARY KEY,
            symbol TEXT NOT NULL,
            quantity DOUBLE PRECISION NOT NULL,
            entry_price DOUBLE PRECISION NOT NULL,
            stop_price DOUBLE PRECISION NOT NULL,
            take_price DOUBLE PRECISION NOT NULL,
            invested DOUBLE PRECISION NOT NULL,
            opened_at TEXT NOT NULL
        )
    """)

    db.execute("""
        CREATE TABLE IF NOT EXISTS trades (
            id BIGSERIAL PRIMARY KEY,
            asset TEXT NOT NULL,
            side TEXT NOT NULL,
            price DOUBLE PRECISION NOT NULL,
            quantity DOUBLE PRECISION NOT NULL,
            fee DOUBLE PRECISION NOT NULL,
            pnl DOUBLE PRECISION NOT NULL,
            reason TEXT NOT NULL,
            created_at TEXT NOT NULL
        )
    """)

    db.execute("""
        CREATE TABLE IF NOT EXISTS cooldowns (
            asset TEXT PRIMARY KEY,
            until_at TEXT NOT NULL,
            reason TEXT NOT NULL
        )
    """)

    db.commit()

    print("Banco PostgreSQL Neon conectado e tabelas verificadas.")


# =========================================================
# CÂMBIO E CARTEIRA
# =========================================================

def get_usd_brl():
    configured = os.getenv("USD_BRL_RATE")

    if configured:
        rate = float(configured)

        if rate > 0:
            return rate

    url = "https://open.er-api.com/v6/latest/USD"

    request = urllib.request.Request(
        url,
        headers={"User-Agent": "AutoTraderIA/4.4.0"}
    )

    with urllib.request.urlopen(request, timeout=12) as response:
        data = json.loads(response.read().decode())

    rate = float(data["rates"]["BRL"])

    if rate <= 0:
        raise ValueError("Cotação USD/BRL inválida.")

    return rate


def initialize_wallet():
    existing = db.execute(
        "SELECT * FROM wallet WHERE id=1"
    ).fetchone()

    if existing:
        print("Carteira existente encontrada no Neon.")
        return

    fx = get_usd_brl()
    initial_usd = INITIAL_CAPITAL_BRL / fx

    db.execute(
        """
        INSERT INTO wallet
        (id, cash, initial_usd, initial_brl, fx)
        VALUES (1, %s, %s, %s, %s)
        """,
        (
            initial_usd,
            initial_usd,
            INITIAL_CAPITAL_BRL,
            fx
        )
    )

    db.commit()

    print("Carteira virtual inicializada.")


def wallet_data():
    wallet = db.execute(
        "SELECT * FROM wallet WHERE id=1"
    ).fetchone()

    positions = db.execute(
        "SELECT * FROM positions ORDER BY asset"
    ).fetchall()

    return wallet, positions


# =========================================================
# INDICADORES TÉCNICOS
# =========================================================

def ema(values, period):
    if len(values) < period:
        return None

    multiplier = 2 / (period + 1)
    result = sum(values[:period]) / period

    for value in values[period:]:
        result = (value - result) * multiplier + result

    return result


def rsi(values, period=14):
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

    return 100 - (100 / (1 + rs))


def analyze(candles):
    if len(candles) < 205:
        raise ValueError("Histórico insuficiente.")

    # Ignora o candle ainda em formação.
    closes = [float(c[4]) for c in candles[:-1]]

    price = closes[-1]

    ema9 = ema(closes, 9)
    ema21 = ema(closes, 21)
    ema200 = ema(closes, 200)
    rsi14 = rsi(closes, 14)

    if any(
        x is None
        for x in (ema9, ema21, ema200, rsi14)
    ):
        raise ValueError(
            "Não foi possível calcular os indicadores."
        )

    signal = "AGUARDAR"
    reason = "Sem confirmação suficiente."

    if (
        ema9 > ema21
        and price > ema200
        and 50 <= rsi14 < 70
    ):
        signal = "COMPRA"
        reason = "Tendência positiva e RSI favorável."

    elif (
        ema9 < ema21
        and price < ema200
        and 30 < rsi14 <= 50
    ):
        signal = "VENDA"
        reason = "Tendência negativa e RSI favorável."

    elif rsi14 >= 70:
        reason = "RSI elevado."

    elif rsi14 <= 30:
        reason = "RSI baixo."

    return {
        "price": price,
        "ema9": ema9,
        "ema21": ema21,
        "ema200": ema200,
        "rsi14": rsi14,
        "signal": signal,
        "reason": reason
    }


# =========================================================
# CONTROLE DE COOLDOWN
# =========================================================

def get_active_cooldown(asset):
    row = db.execute(
        "SELECT * FROM cooldowns WHERE asset=%s",
        (asset,)
    ).fetchone()

    if not row:
        return None

    try:
        until = datetime.fromisoformat(row["until_at"])

        if until.tzinfo is None:
            until = until.replace(tzinfo=timezone.utc)

        if datetime.now(timezone.utc) < until:
            return row

        db.execute(
            "DELETE FROM cooldowns WHERE asset=%s",
            (asset,)
        )

        db.commit()

        return None

    except Exception:
        db.execute(
            "DELETE FROM cooldowns WHERE asset=%s",
            (asset,)
        )

        db.commit()

        return None


# =========================================================
# FECHAMENTO DE POSIÇÃO SIMULADA
# =========================================================

def close_position(asset, price, reason):
    position = db.execute(
        "SELECT * FROM positions WHERE asset=%s",
        (asset,)
    ).fetchone()

    if not position:
        return None

    quantity = float(position["quantity"])

    gross = quantity * price
    fee = gross * FEE_PERCENT
    net = gross - fee

    entry_cost = float(position["invested"])
    pnl = net - entry_cost

    db.execute(
        "UPDATE wallet SET cash=cash+%s WHERE id=1",
        (net,)
    )

    db.execute(
        """
        INSERT INTO trades
        (asset, side, price, quantity, fee, pnl, reason, created_at)
        VALUES (%s, 'VENDA', %s, %s, %s, %s, %s, %s)
        """,
        (
            asset,
            price,
            quantity,
            fee,
            pnl,
            reason,
            now()
        )
    )

    db.execute(
        "DELETE FROM positions WHERE asset=%s",
        (asset,)
    )

    if reason == "STOP_LOSS":
        until = (
            datetime.now(timezone.utc)
            + timedelta(
                minutes=STOP_LOSS_COOLDOWN_MINUTES
            )
        ).isoformat()

        db.execute(
            """
            INSERT INTO cooldowns
            (asset, until_at, reason)
            VALUES (%s, %s, %s)
            ON CONFLICT (asset)
            DO UPDATE SET
                until_at = EXCLUDED.until_at,
                reason = EXCLUDED.reason
            """,
            (asset, until, reason)
        )

    db.commit()

    return {
        "asset": asset,
        "side": "VENDA",
        "price": price,
        "gross_usd": gross,
        "fee_usd": fee,
        "net_usd": net,
        "pnl_usd": pnl,
        "reason": reason
    }


# =========================================================
# MOTOR DE SIMULAÇÃO
# =========================================================

def process_simulation(asset, symbol, price, signal):
    position = db.execute(
        "SELECT * FROM positions WHERE asset=%s",
        (asset,)
    ).fetchone()

    if position:
        if price <= position["stop_price"]:
            return close_position(
                asset, price, "STOP_LOSS"
            )

        if price >= position["take_price"]:
            return close_position(
                asset, price, "TAKE_PROFIT"
            )

        if signal == "VENDA":
            return close_position(
                asset, price, "SINAL_VENDA"
            )

        return None

    if signal != "COMPRA":
        return None

    cooldown = get_active_cooldown(asset)

    if cooldown:
        return {
            "asset": asset,
            "side": "BLOQUEADO",
            "reason": "COOLDOWN_STOP_LOSS",
            "cooldown_until": cooldown["until_at"]
        }

    wallet = db.execute(
        "SELECT * FROM wallet WHERE id=1"
    ).fetchone()

    if not wallet:
        return None

    initial_usd = float(wallet["initial_usd"])
    available = float(wallet["cash"])

    # Teto total por ativo, incluindo taxa de compra.
    max_total_per_asset = (
        initial_usd * ALLOCATION_PER_ASSET
    )

    # Reserva mínima de 10% do capital inicial.
    reserve_usd = initial_usd * RESERVE_PERCENT
    spendable = max(0.0, available - reserve_usd)

    total_cost = min(
        max_total_per_asset,
        spendable
    )

    investment = total_cost / (1 + FEE_PERCENT)

    if investment < MIN_ORDER_USD:
        return {
            "asset": asset,
            "side": "NENHUMA",
            "reason": "RESERVA_OU_SALDO_INSUFICIENTE"
        }

    fee = investment * FEE_PERCENT
    total_cost = investment + fee
    quantity = investment / price

    if total_cost > spendable or total_cost > available:
        return None

    db.execute(
        "UPDATE wallet SET cash=cash-%s WHERE id=1",
        (total_cost,)
    )

    db.execute(
        """
        INSERT INTO positions
        (asset, symbol, quantity, entry_price,
         stop_price, take_price, invested, opened_at)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
        """,
        (
            asset,
            symbol,
            quantity,
            price,
            price * (1 - STOP_LOSS_PERCENT),
            price * (1 + TAKE_PROFIT_PERCENT),
            total_cost,
            now()
        )
    )

    db.execute(
        """
        INSERT INTO trades
        (asset, side, price, quantity, fee, pnl, reason, created_at)
        VALUES (%s, 'COMPRA', %s, %s, %s, 0, %s, %s)
        """,
        (
            asset,
            price,
            quantity,
            fee,
            "SINAL_COMPRA",
            now()
        )
    )

    db.commit()

    return {
        "asset": asset,
        "side": "COMPRA",
        "price": price,
        "quantity": quantity,
        "investment_usd": investment,
        "fee_usd": fee,
        "total_cost_usd": total_cost,
        "reason": "SINAL_COMPRA"
    }


# =========================================================
# ANÁLISE DOS MERCADOS
# =========================================================

async def scan_markets():
    global last_scan, last_results

    if db is None:
        raise RuntimeError(
            "Banco de simulação indisponível."
        )

    async with simulation_lock:
        results = []

        markets = await asyncio.to_thread(
            exchange.load_markets
        )

        for asset in ASSETS:
            symbol = f"{asset}/{QUOTE}"

            try:
                market = markets.get(symbol)

                if (
                    not market
                    or not market.get("spot")
                    or market.get("active") is False
                ):
                    raise ValueError(
                        "Par Spot indisponível ou inativo."
                    )

                candles = await asyncio.to_thread(
                    exchange.fetch_ohlcv,
                    symbol,
                    timeframe=TIMEFRAME,
                    limit=220
                )

                analysis = analyze(candles)

                simulation = process_simulation(
                    asset,
                    symbol,
                    analysis["price"],
                    analysis["signal"]
                )

                results.append({
                    "asset": asset,
                    "symbol": symbol,
                    **analysis,
                    "simulation": simulation,
                    "status": "OK"
                })

            except Exception as error:
                results.append({
                    "asset": asset,
                    "symbol": symbol,
                    "signal": "ERROR",
                    "reason": str(error)[:250],
                    "status": "ERROR"
                })

            await asyncio.sleep(1)

        last_scan = now()
        last_results = results

        return results


async def monitor_loop():
    global running

    while running:
        try:
            await scan_markets()

        except asyncio.CancelledError:
            raise

        except Exception as error:
            print(
                "Erro no monitoramento:",
                str(error)
            )

        try:
            await asyncio.sleep(SCAN_INTERVAL)

        except asyncio.CancelledError:
            raise


# =========================================================
# INICIALIZAÇÃO DO APLICATIVO
# =========================================================

@asynccontextmanager
async def lifespan(app):
    global monitor_task, running

    connect_db()

    try:
        initialize_wallet()

    except Exception as error:
        print(
            "Carteira não inicializada:",
            str(error)
        )

    yield

    running = False

    if monitor_task:
        monitor_task.cancel()

        try:
            await monitor_task

        except asyncio.CancelledError:
            pass

    if db:
        db.close()


app = FastAPI(
    title="AutoTrader IA",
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
# STATUS
# =========================================================

@app.get("/api/health")
async def health():
    return {
        "status": "online",
        "app": "AutoTrader IA",
        "version": APP_VERSION,
        "exchange": "kraken",
        "quote_currency": QUOTE,
        "database": "PostgreSQL Neon",
        "time": now()
    }


@app.get("/api/status")
async def status():
    return {
        "app": "AutoTrader IA",
        "version": APP_VERSION,
        "exchange": "Kraken",
        "market_type": "Spot",
        "quote_currency": QUOTE,
        "database": "PostgreSQL Neon",
        "assets": ASSETS,
        "timeframe": TIMEFRAME,
        "running": running,
        "orders_enabled": ORDERS_ENABLED,
        "simulation_enabled": True,
        "reserve_percent": RESERVE_PERCENT * 100,
        "allocation_per_asset_percent": (
            ALLOCATION_PER_ASSET * 100
        ),
        "stop_loss_cooldown_minutes": (
            STOP_LOSS_COOLDOWN_MINUTES
        ),
        "last_scan": last_scan
    }


# =========================================================
# MERCADOS DISPONÍVEIS
# =========================================================

@app.get("/api/markets")
async def markets():
    try:
        loaded = await asyncio.to_thread(
            exchange.load_markets
        )

        return {
            "exchange": "Kraken",
            "quote_currency": QUOTE,
            "markets": [
                {
                    "asset": asset,
                    "symbol": f"{asset}/{QUOTE}",
                    "available": (
                        f"{asset}/{QUOTE}" in loaded
                        and bool(
                            loaded[f"{asset}/{QUOTE}"].get("spot")
                        )
                        and loaded[
                            f"{asset}/{QUOTE}"
                        ].get("active") is not False
                    )
                }
                for asset in ASSETS
            ]
        }

    except Exception as error:
        raise HTTPException(
            503,
            str(error)[:250]
        )


# =========================================================
# ANÁLISE MANUAL
# =========================================================

@app.get("/api/scan")
async def scan():
    try:
        results = await scan_markets()

        return {
            "time": last_scan,
            "exchange": "Kraken",
            "quote_currency": QUOTE,
            "timeframe": TIMEFRAME,
            "results": results
        }

    except Exception as error:
        raise HTTPException(
            503,
            str(error)[:250]
        )


# =========================================================
# INICIAR MONITORAMENTO
# =========================================================

@app.post("/api/start")
async def start():
    global running, monitor_task

    if db is None:
        raise HTTPException(
            503,
            "Banco de simulação indisponível."
        )

    try:
        wallet = db.execute(
            "SELECT * FROM wallet WHERE id=1"
        ).fetchone()

    except Exception as error:
        raise HTTPException(
            503,
            "Erro ao consultar carteira: " + str(error)[:180]
        )

    if not wallet:
        raise HTTPException(
            503,
            "Carteira não inicializada. Verifique a cotação USD/BRL."
        )

    if running:
        return {
            "status": "already_running",
            "running": True
        }

    running = True
    monitor_task = asyncio.create_task(
        monitor_loop()
    )

    return {
        "status": "started",
        "running": True,
        "message": (
            "Simulação automática iniciada. "
            "Sem ordens reais."
        )
    }


# =========================================================
# PARAR MONITORAMENTO
# =========================================================

@app.post("/api/stop")
async def stop():
    global running, monitor_task

    running = False

    if monitor_task:
        monitor_task.cancel()
        monitor_task = None

    return {
        "status": "stopped",
        "running": False,
        "message": (
            "Monitoramento parado. "
            "Posições simuladas permanecem abertas."
        )
    }


# =========================================================
# CARTEIRA E PATRIMÔNIO
# =========================================================

@app.get("/api/simulation")
async def simulation():
    if db is None:
        raise HTTPException(
            503,
            "Banco de simulação indisponível."
        )

    try:
        wallet, positions = wallet_data()

    except Exception as error:
        raise HTTPException(
            503,
            "Erro ao consultar Neon: " + str(error)[:180]
        )

    if not wallet:
        raise HTTPException(
            503,
            "Carteira não inicializada. Verifique a cotação USD/BRL."
        )

    open_positions = []
    gross_market_value = 0.0
    estimated_exit_fee = 0.0
    valuation_errors = []

    for position in positions:
        try:
            ticker = await asyncio.to_thread(
                exchange.fetch_ticker,
                position["symbol"]
            )

            price = float(ticker["last"])

            if price <= 0:
                raise ValueError(
                    "Preço inválido recebido da corretora."
                )

            value = price * float(position["quantity"])
            exit_fee = value * FEE_PERCENT
            net_value = value - exit_fee

            gross_market_value += value
            estimated_exit_fee += exit_fee

            open_positions.append({
                "asset": position["asset"],
                "quantity": position["quantity"],
                "entry_price": position["entry_price"],
                "current_price": price,
                "stop_loss": position["stop_price"],
                "take_profit": position["take_price"],
                "market_value_usd": value,
                "estimated_exit_fee_usd": exit_fee,
                "net_liquidation_value_usd": net_value,
                "opened_at": position["opened_at"]
            })

        except Exception as error:
            valuation_errors.append({
                "asset": position["asset"],
                "error": str(error)[:180]
            })

    net_positions_value = (
        gross_market_value - estimated_exit_fee
    )

    gross_equity = (
        float(wallet["cash"]) + gross_market_value
    )

    net_equity = (
        float(wallet["cash"]) + net_positions_value
    )

    pnl = net_equity - float(wallet["initial_usd"])

    return {
        "currency": "USD",
        "initial_capital_brl": wallet["initial_brl"],
        "usd_brl_rate_at_start": wallet["fx"],
        "initial_capital_usd": wallet["initial_usd"],
        "cash_usd": wallet["cash"],
        "positions_value_usd": gross_market_value,
        "estimated_exit_fee_usd": estimated_exit_fee,
        "net_positions_value_usd": net_positions_value,
        "gross_equity_usd": gross_equity,
        "equity_usd": net_equity,
        "profit_loss_usd": pnl,
        "profit_loss_percent": (
            pnl / wallet["initial_usd"] * 100
            if wallet["initial_usd"] else 0
        ),
        "valuation_complete": (
            len(valuation_errors) == 0
        ),
        "valuation_errors": valuation_errors,
        "open_positions": open_positions,
        "time": now()
    }


# =========================================================
# HISTÓRICO
# =========================================================

@app.get("/api/history")
async def history():
    if db is None:
        raise HTTPException(
            503,
            "Banco de simulação indisponível."
        )

    rows = db.execute(
        "SELECT * FROM trades ORDER BY id DESC LIMIT 100"
    ).fetchall()

    return {
        "count": len(rows),
        "trades": [dict(row) for row in rows]
    }


# =========================================================
# BACKUP
# =========================================================

@app.get("/api/backup")
async def backup():
    if db is None:
        raise HTTPException(
            503,
            "Banco de simulação indisponível."
        )

    wallet = db.execute(
        "SELECT * FROM wallet"
    ).fetchall()

    positions = db.execute(
        "SELECT * FROM positions"
    ).fetchall()

    trades = db.execute(
        "SELECT * FROM trades ORDER BY id"
    ).fetchall()

    cooldowns = db.execute(
        "SELECT * FROM cooldowns"
    ).fetchall()

    return JSONResponse({
        "app": "AutoTrader IA",
        "version": APP_VERSION,
        "database": "PostgreSQL Neon",
        "exported_at": now(),
        "wallet": [dict(row) for row in wallet],
        "positions": [dict(row) for row in positions],
        "trades": [dict(row) for row in trades],
        "cooldowns": [dict(row) for row in cooldowns]
    })


# =========================================================
# REINICIAR SIMULAÇÃO
# =========================================================

@app.post("/api/reset-simulation")
async def reset_simulation():
    if db is None:
        raise HTTPException(
            503,
            "Banco de simulação indisponível."
        )

    if running:
        raise HTTPException(
            409,
            "Pare o monitoramento antes de reiniciar a simulação."
        )

    db.execute("DELETE FROM positions")
    db.execute("DELETE FROM trades")
    db.execute("DELETE FROM cooldowns")
    db.execute("DELETE FROM wallet")
    db.commit()

    try:
        initialize_wallet()

    except Exception as error:
        raise HTTPException(
            503,
            "Não foi possível reinicializar a carteira: "
            + str(error)[:180]
        )

    return {
        "status": "reset",
        "message": "Carteira virtual reiniciada."
    }


# =========================================================
# CONSULTA DE CONTA KRAKEN — SOMENTE LEITURA
# =========================================================

@app.get("/api/account")
async def account(
    x_app_token: str = Header(default="")
):
    if not ACCESS_TOKEN or x_app_token != ACCESS_TOKEN:
        raise HTTPException(
            401,
            "Token inválido."
        )

    if not API_KEY or not API_SECRET:
        raise HTTPException(
            503,
            "Chaves Kraken não configuradas."
        )

    try:
        private_exchange = ccxt.kraken({
            "apiKey": API_KEY,
            "secret": API_SECRET,
            "enableRateLimit": True,
            "timeout": 20000
        })

        balance = await asyncio.to_thread(
            private_exchange.fetch_balance
        )

        assets = [
            "USD", "BTC", "ETH", "ADA", "SOL"
        ]

        return {
            "status": "success",
            "balances": {
                asset: balance.get(asset, {})
                for asset in assets
            }
        }

    except Exception as error:
        raise HTTPException(
            502,
            str(error)[:250]
        )


# =========================================================
# ORDENS REAIS — BLOQUEADAS
# =========================================================

@app.post("/api/order")
async def order():
    raise HTTPException(
        403,
        "Ordens reais bloqueadas nesta versão."
    )


# =========================================================
# INTERFACE MOBILE
# =========================================================

HTML_PAGE = """
<!DOCTYPE html>
<html lang="pt-BR">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<meta name="theme-color" content="#101827">
<title>AutoTrader IA v4.4.0</title>

<style>
body {
    background:#0b1220;
    color:#f1f5f9;
    font-family:Arial;
    margin:0;
    padding:16px
}

.card {
    background:#151f31;
    border:1px solid #29374d;
    border-radius:14px;
    padding:16px;
    margin:12px 0
}

button {
    border:0;
    border-radius:9px;
    padding:13px;
    margin:4px;
    background:#2563eb;
    color:white;
    font-weight:bold
}

.stop {
    background:#dc2626
}

h1 {
    font-size:24px
}

small {
    color:#94a3b8
}

.good {
    color:#22c55e
}

.bad {
    color:#f87171
}

.warning {
    color:#facc15
}

.asset {
    font-weight:bold;
    font-size:18px
}
</style>
</head>

<body>

<h1>🤖 AutoTrader IA</h1>

<small>
Kraken Spot • USD • Versão 4.4.0 • Simulação • Neon PostgreSQL
</small>

<div class="card">
    <h3>Monitoramento</h3>

    <p id="status">Carregando...</p>

    <button onclick="control('start')">
        INICIAR SIMULAÇÃO
    </button>

    <button class="stop" onclick="control('stop')">
        PARAR
    </button>

    <button onclick="scan()">
        ANALISAR AGORA
    </button>
</div>

<div class="card">
    <h3>Carteira virtual</h3>

    <div id="wallet">Carregando...</div>

    <button onclick="loadWallet()">
        ATUALIZAR SALDO
    </button>
</div>

<div class="card">
    <h3>Mercado</h3>

    <div id="results">
        Aguardando análise...
    </div>
</div>

<div class="card">
    <h3>Histórico de operações</h3>

    <div id="history">Carregando...</div>

    <button onclick="loadHistory()">
        ATUALIZAR HISTÓRICO
    </button>
</div>

<div class="card">
    <h3>Proteção de capital</h3>

    <small>
        Capital inicial: R$100<br>
        Ativos: BTC, ETH, ADA e SOL<br>
        Reserva mínima: 10% do capital inicial<br>
        Limite por ativo: 22,5% incluindo taxa de compra<br>
        Stop-loss: 2%<br>
        Take-profit: 4%<br>
        Taxa simulada: 0,26% por operação<br>
        Bloqueio após stop-loss: 45 minutos<br>
        Banco: PostgreSQL Neon<br>
        Ordens reais: DESATIVADAS
    </small>
</div>

<script>

async function api(path, method="GET") {
    const response = await fetch(path, {method});
    const data = await response.json();

    if (!response.ok) {
        throw new Error(data.detail || "Erro");
    }

    return data;
}


async function control(action) {
    try {
        const data = await api(
            "/api/" + action,
            "POST"
        );

        document.getElementById("status").textContent =
            data.message || data.status;

        loadStatus();

    } catch(e) {
        alert(e.message);
    }
}


async function loadStatus() {
    try {
        const data = await api("/api/status");

        document.getElementById("status").innerHTML =
            "Conexão: <span class='good'>ONLINE</span><br>" +
            "Monitoramento: " +
            (data.running ? "ATIVO" : "PARADO") +
            "<br>Versão: " + data.version +
            "<br>Banco: PostgreSQL Neon" +
            "<br>Ordens reais: BLOQUEADAS";

    } catch(e) {
        document.getElementById("status").textContent =
            e.message;
    }
}


async function scan() {
    const box = document.getElementById("results");

    box.textContent = "Analisando os mercados...";

    try {
        const data = await api("/api/scan");

        box.innerHTML = "";

        data.results.forEach(item => {
            const div = document.createElement("div");
            div.className = "card";

            const title = document.createElement("div");
            title.className = "asset";
            title.textContent = item.symbol;

            const price = document.createElement("p");

            price.textContent = item.price !== undefined
                ? "Preço: " +
                  Number(item.price).toFixed(6) +
                  " USD"
                : "Preço indisponível";

            const signal = document.createElement("p");

            signal.textContent = "Sinal: " + item.signal;

            signal.className =
                item.signal === "COMPRA"
                    ? "good"
                    : item.signal === "VENDA"
                    ? "bad"
                    : "warning";

            const reason = document.createElement("small");

            reason.textContent = item.reason;

            const simulation = document.createElement("p");

            simulation.textContent = item.simulation
                ? "Simulação: " +
                  item.simulation.side +
                  " — " +
                  item.simulation.reason
                : "Nenhuma operação simulada nesta análise.";

            div.append(
                title,
                price,
                signal,
                reason,
                simulation
            );

            box.appendChild(div);
        });

        loadWallet();
        loadHistory();

    } catch(e) {
        box.textContent = "Erro: " + e.message;
    }
}


async function loadWallet() {
    try {
        const w = await api("/api/simulation");

        const resultClass =
            w.profit_loss_usd >= 0 ? "good" : "bad";

        document.getElementById("wallet").innerHTML =
            "Capital inicial: R$ " +
            Number(w.initial_capital_brl).toFixed(2) +

            "<br>Conversão inicial: " +
            Number(w.usd_brl_rate_at_start).toFixed(4) +
            " BRL/USD" +

            "<br>Saldo livre: US$ " +
            Number(w.cash_usd).toFixed(4) +

            "<br>Posições (bruto): US$ " +
            Number(w.positions_value_usd).toFixed(4) +

            "<br>Taxa estimada de saída: US$ " +
            Number(w.estimated_exit_fee_usd).toFixed(4) +

            "<br>Posições (líquido estimado): US$ " +
            Number(w.net_positions_value_usd).toFixed(4) +

            "<br>Patrimônio líquido estimado: US$ " +
            Number(w.equity_usd).toFixed(4) +

            "<br>Resultado estimado: <span class='" +
            resultClass + "'>US$ " +
            Number(w.profit_loss_usd).toFixed(4) +
            " (" +
            Number(w.profit_loss_percent).toFixed(2) +
            "%)</span>" +

            (w.valuation_complete
                ? ""
                : "<br><span class='warning'>" +
                  "Atenção: cotação indisponível para " +
                  "uma ou mais posições. Resultado incompleto." +
                  "</span>");

    } catch(e) {
        document.getElementById("wallet").textContent =
            e.message;
    }
}


async function loadHistory() {
    try {
        const data = await api("/api/history");

        const box = document.getElementById("history");

        box.innerHTML = "";

        if (!data.trades.length) {
            box.textContent =
                "Nenhuma operação registrada.";

            return;
        }

        data.trades.forEach(t => {
            const p = document.createElement("p");

            p.textContent =
                t.asset + " | " +
                t.side +
                " | US$ " +
                Number(t.price).toFixed(6) +
                " | " +
                t.reason +
                (t.side === "VENDA"
                    ? " | Resultado: US$ " +
                      Number(t.pnl).toFixed(4)
                    : "");

            box.appendChild(p);
        });

    } catch(e) {
        document.getElementById("history").textContent =
            e.message;
    }
}


loadStatus();
loadWallet();
loadHistory();

setInterval(loadStatus, 15000);
setInterval(loadWallet, 30000);

</script>

</body>
</html>
"""
