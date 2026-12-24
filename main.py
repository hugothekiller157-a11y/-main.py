
import asyncio
import os
import threading
from datetime import datetime, timezone

import ccxt
from fastapi import FastAPI, HTTPException
from fastapi.responses import HTMLResponse

# ==========================================
# BINANCE AUTOTRADER IA
# Fonte de dados: Kraken Spot pública
# Sem chaves de API e sem ordens reais
# ==========================================

APP_NAME = "Binance AutoTrader IA"
EXCHANGE_NAME = "Kraken"

TIMEFRAME = os.getenv("TIMEFRAME", "15m")
POLL_SECONDS = max(30, int(os.getenv("POLL_SECONDS", "60")))
CANDLE_LIMIT = 250

SYMBOLS = [
    "BTC/USD",
    "ETH/USD",
    "ADA/USD",
    "SOL/USD"
]

ORDERS_ENABLED = False

exchange = ccxt.kraken({
    "enableRateLimit": True,
    "timeout": 20000
})

app = FastAPI(
    title=APP_NAME,
    version="2.0.0"
)

running = False
last_scan = None
last_results = []
last_error = None

scan_lock = asyncio.Lock()
monitor_task = None


# ==========================================
# INDICADORES
# ==========================================

def ema(values, period):

    if len(values) < period:
        return None

    result = sum(values[:period]) / period
    alpha = 2 / (period + 1)

    for value in values[period:]:
        result = (
            value * alpha +
            result * (1 - alpha)
        )

    return result


def rsi(values, period=14):

    if len(values) <= period:
        return None

    gains = []
    losses = []

    for i in range(1, len(values)):
        change = values[i] - values[i - 1]
        gains.append(max(change, 0))
        losses.append(max(-change, 0))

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


def analyze(closes):

    if len(closes) < 205:
        return {
            "signal": "WAIT",
            "reason": "Dados insuficientes para os indicadores."
        }

    ema9 = ema(closes, 9)
    ema21 = ema(closes, 21)
    ema200 = ema(closes, 200)
    rsi14 = rsi(closes, 14)

    price = closes[-1]

    if any(value is None for value in [
        ema9, ema21, ema200, rsi14
    ]):
        return {
            "signal": "WAIT",
            "reason": "Não foi possível calcular os indicadores."
        }

    if (
        ema9 > ema21
        and price > ema200
        and 45 <= rsi14 <= 68
    ):
        signal = "BUY_SETUP"
        reason = (
            "Possível configuração técnica favorável. "
            "Não é uma ordem de compra."
        )
    else:
        signal = "WAIT"
        reason = "Condições técnicas de entrada não confirmadas."

    return {
        "signal": signal,
        "reason": reason,
        "ema9": round(ema9, 8),
        "ema21": round(ema21, 8),
        "ema200": round(ema200, 8),
        "rsi14": round(rsi14, 2)
    }


# ==========================================
# CONSULTA DE MERCADO KRAKEN
# ==========================================

def scan_market():

    global last_scan
    global last_results
    global last_error

    results = []

    try:
        exchange.load_markets()
    except Exception as error:
        last_error = str(error)
        raise RuntimeError(
            "Não foi possível carregar os mercados da Kraken: "
            + str(error)
        )

    for symbol in SYMBOLS:

        try:

            if symbol not in exchange.markets:
                raise ValueError(
                    "Par não encontrado na Kraken: " + symbol
                )

            candles = exchange.fetch_ohlcv(
                symbol,
                timeframe=TIMEFRAME,
                limit=CANDLE_LIMIT
            )

            if not candles or len(candles) < 205:
                raise ValueError(
                    "Histórico insuficiente de candles."
                )

            # Ignora o candle mais recente, que pode
            # ainda estar em formação.
            closed_candles = candles[:-1]

            closes = [
                float(candle[4])
                for candle in closed_candles
            ]

            ticker = exchange.fetch_ticker(symbol)

            analysis = analyze(closes)

            results.append({
                "symbol": symbol,
                "price": ticker.get("last"),
                "change_24h": ticker.get("percentage"),
                "signal": analysis["signal"],
                "reason": analysis["reason"],
                "indicators": {
                    key: value
                    for key, value in analysis.items()
                    if key not in ("signal", "reason")
                },
                "source": EXCHANGE_NAME
            })

        except Exception as error:

            results.append({
                "symbol": symbol,
                "price": None,
                "signal": "ERROR",
                "reason": str(error),
                "source": EXCHANGE_NAME
            })

    last_results = results
    last_scan = datetime.now(timezone.utc).isoformat()

    errors = [
        item for item in results
        if item["signal"] == "ERROR"
    ]

    last_error = (
        f"{len(errors)} ativo(s) com erro."
        if errors else None
    )

    return results


async def safe_scan():

    async with scan_lock:
        return await asyncio.to_thread(scan_market)


# ==========================================
# MONITORAMENTO AUTOMÁTICO
# ==========================================

async def monitoring_loop():

    global running

    while running:

        try:
            await safe_scan()

        except Exception as error:
            global last_error
            last_error = str(error)

        if not running:
            break

        await asyncio.sleep(POLL_SECONDS)


# ==========================================
# PAINEL HTML
# ==========================================

HTML = """
<!DOCTYPE html>
<html lang="pt-BR">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<meta name="theme-color" content="#101827">
<title>Binance AutoTrader IA</title>

<style>
* { box-sizing: border-box; }

body {
    margin: 0;
    padding: 18px;
    background: #0b1220;
    color: white;
    font-family: Arial, sans-serif;
}

main {
    max-width: 900px;
    margin: auto;
}

h1 { color: #f0b90b; }

.notice {
    background: #332a16;
    border: 1px solid #705a24;
    padding: 15px;
    border-radius: 12px;
    margin: 18px 0;
    line-height: 1.5;
}

button {
    border: 0;
    border-radius: 9px;
    padding: 13px 16px;
    margin: 5px 3px;
    font-weight: bold;
    background: #f0b90b;
    color: #111;
}

.secondary {
    background: #26364d;
    color: white;
}

.grid {
    display: grid;
    grid-template-columns:
    repeat(auto-fit, minmax(220px, 1fr));
    gap: 12px;
    margin-top: 15px;
}

.card {
    background: #131f31;
    border: 1px solid #26364d;
    border-radius: 12px;
    padding: 16px;
    overflow-wrap: anywhere;
}

.price {
    font-size: 22px;
    font-weight: bold;
    margin: 12px 0;
}

.buy {
    color: #65e6a5;
    font-weight: bold;
}

.wait {
    color: #ffdf91;
    font-weight: bold;
}

.error {
    color: #ff7777;
    font-weight: bold;
}

.small {
    color: #aab8cc;
    font-size: 13px;
    line-height: 1.5;
}

</style>
</head>

<body>
<main>

<h1>Binance AutoTrader IA</h1>

<p class="small">
Análise técnica de criptomoedas | Dados públicos Kraken
</p>

<div class="notice">
<strong>PROTEÇÃO ATIVA</strong><br>
Consulta pública de mercado. Nenhuma ordem é enviada.
Não é necessário fornecer chave da Binance ou Kraken.
</div>

<button onclick="scan()">ANALISAR MERCADO</button>
<button class="secondary" onclick="start()">INICIAR MONITORAMENTO</button>
<button class="secondary" onclick="stop()">PAUSAR</button>

<h2>Ativos monitorados</h2>
<div id="cards" class="grid">
    <div class="card">Aguardando análise...</div>
</div>

<h3>Status do sistema</h3>
<div id="status" class="card small">Conectando...</div>
<p id="updated" class="small"></p>

</main>

<script>

async function request(path, method="GET") {
    const response = await fetch(path, {method});
    const data = await response.json();

    if (!response.ok) {
        throw new Error(data.detail || "Erro na consulta");
    }

    return data;
}

function formatPrice(value) {
    if (value === null || value === undefined) {
        return "—";
    }

    return Number(value).toLocaleString("pt-BR", {
        maximumFractionDigits: 8
    });
}

function makeElement(tag, className, text) {
    const el = document.createElement(tag);
    el.className = className || "";
    el.textContent = text || "";
    return el;
}

function render(results) {

    const cards = document.getElementById("cards");
    cards.replaceChildren();

    for (const item of results) {

        const card = makeElement("div", "card", "");
        card.appendChild(
            makeElement("strong", "", item.symbol)
        );

        card.appendChild(
            makeElement(
                "div",
                "price",
                formatPrice(item.price) + " USD"
            )
        );

        let signalText = "AGUARDAR";
        let signalClass = "wait";

        if (item.signal === "BUY_SETUP") {
            signalText = "POSSÍVEL SETUP";
            signalClass = "buy";
        }

        if (item.signal === "ERROR") {
            signalText = "ERRO";
            signalClass = "error";
        }

        card.appendChild(
            makeElement("div", signalClass, signalText)
        );

        card.appendChild(
            makeElement("p", "small", item.reason)
        );

        if (item.change_24h !== undefined &&
            item.change_24h !== null) {
            card.appendChild(
                makeElement(
                    "p",
                    "small",
                    "Variação 24h: " +
                    formatPrice(item.change_24h) + "%"
                )
            );
        }

        if (item.indicators) {
            const i = item.indicators;

            card.appendChild(
                makeElement(
                    "p",
                    "small",
                    "EMA 9: " + formatPrice(i.ema9) +
                    " | EMA 21: " + formatPrice(i.ema21)
                )
            );

            card.appendChild(
                makeElement(
                    "p",
                    "small",
                    "EMA 200: " + formatPrice(i.ema200) +
                    " | RSI: " + formatPrice(i.rsi14)
                )
            );
        }

        card.appendChild(
            makeElement("p", "small", "Fonte: Kraken")
        );

        cards.appendChild(card);
    }
}

async function scan() {

    const status = document.getElementById("status");
    status.textContent = "Consultando dados públicos da Kraken...";

    try {
        const data = await request("/api/scan", "POST");
        render(data.results);

        document.getElementById("updated").textContent =
            "Última análise: " +
            new Date(data.last_scan).toLocaleString("pt-BR");

        status.textContent =
            "Consulta concluída. Ordens reais desativadas.";

    } catch (error) {
        status.textContent = error.message;
    }
}

async function start() {

    const status = document.getElementById("status");

    try {
        const data = await request("/api/start", "POST");
        status.textContent = data.message;
    } catch (error) {
        status.textContent = error.message;
    }
}

async function stop() {

    const status = document.getElementById("status");

    try {
        const data = await request("/api/stop", "POST");
        status.textContent = data.message;
    } catch (error) {
        status.textContent = error.message;
    }
}

async function refreshStatus() {

    try {
        const data = await request("/api/status");

        document.getElementById("status").textContent =
            data.running
            ? "Monitoramento automático ativo."
            : "Sistema online. Monitoramento pausado.";

        if (data.results && data.results.length) {
            render(data.results);
        }

    } catch (error) {
        document.getElementById("status").textContent =
            error.message;
    }
}

refreshStatus();

</script>
</body>
</html>
"""


# ==========================================
# ROTAS
# ==========================================

@app.get("/", response_class=HTMLResponse)
async def home():
    return HTML


@app.get("/api/health")
async def health():

    return {
        "status": "online",
        "application": APP_NAME,
        "data_source": EXCHANGE_NAME,
        "orders_enabled": ORDERS_ENABLED
    }


@app.get("/api/status")
async def status():

    return {
        "running": running,
        "mode": "public_market_data",
        "exchange": EXCHANGE_NAME,
        "symbols": SYMBOLS,
        "timeframe": TIMEFRAME,
        "last_scan": last_scan,
        "results": last_results,
        "error": last_error,
        "orders_enabled": ORDERS_ENABLED,
        "message": (
            "Dados públicos da Kraken. "
            "Execução de ordens desativada."
        )
    }


@app.post("/api/scan")
async def scan():

    try:
        results = await safe_scan()

        return {
            "results": results,
            "last_scan": last_scan,
            "exchange": EXCHANGE_NAME,
            "orders_enabled": ORDERS_ENABLED
        }

    except Exception as error:
        raise HTTPException(
            status_code=502,
            detail=str(error)
        )


@app.post("/api/start")
async def start():

    global running
    global monitor_task

    if running and monitor_task and not monitor_task.done():
        return {
            "running": True,
            "message": "Monitoramento já está ativo."
        }

    running = True
    monitor_task = asyncio.create_task(monitoring_loop())

    return {
        "running": True,
        "message": "Monitoramento automático iniciado."
    }


@app.post("/api/stop")
async def stop():

    global running
    global monitor_task

    running = False

    if monitor_task and not monitor_task.done():
        monitor_task.cancel()

    return {
        "running": False,
        "message": "Monitoramento pausado."
    }
