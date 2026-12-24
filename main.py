
import os
from datetime import datetime, timezone

import ccxt
from fastapi import FastAPI, HTTPException
from fastapi.responses import HTMLResponse

# ==========================================
# BINANCE AUTOTRADER IA
# Versão inicial: análise de mercado
# Sem envio de ordens reais
# ==========================================

APP_MODE = os.getenv("APP_MODE", "testnet")
TIMEFRAME = os.getenv("TIMEFRAME", "15m")
SYMBOLS = os.getenv(
    "SYMBOLS",
    "BTC/USDT,ETH/USDT,ADA/USDT,SOL/USDT"
).split(",")

API_KEY = os.getenv("BINANCE_API_KEY", "")
API_SECRET = os.getenv("BINANCE_API_SECRET", "")

# Proteção permanente nesta versão
ORDERS_ENABLED = False

app = FastAPI(
    title="Binance AutoTrader IA",
    version="1.0.0"
)

exchange_config = {
    "enableRateLimit": True,
    "timeout": 20000
}

if API_KEY and API_SECRET:
    exchange_config["apiKey"] = API_KEY
    exchange_config["secret"] = API_SECRET

exchange = ccxt.binance(exchange_config)

if APP_MODE == "testnet":
    exchange.set_sandbox_mode(True)

running = False
last_scan = None
last_results = []


# ==========================================
# INDICADORES
# ==========================================

def ema(values, period):

    if len(values) < period:
        return None

    alpha = 2 / (period + 1)

    result = sum(values[:period]) / period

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
        return 100

    rs = avg_gain / avg_loss

    return 100 - (100 / (1 + rs))


def analyze(closes):

    if len(closes) < 205:

        return {
            "signal": "WAIT",
            "reason": "Dados insuficientes."
        }

    ema9 = ema(closes, 9)
    ema21 = ema(closes, 21)
    ema200 = ema(closes, 200)
    rsi14 = rsi(closes, 14)

    price = closes[-1]

    if (
        ema9 is not None
        and ema21 is not None
        and ema200 is not None
        and rsi14 is not None
    ):

        if (
            ema9 > ema21
            and price > ema200
            and 45 <= rsi14 <= 68
        ):

            signal = "BUY_SETUP"
            reason = "Possível oportunidade. Aguardar confirmação."

        else:

            signal = "WAIT"
            reason = "Condições de entrada não confirmadas."

        return {
            "signal": signal,
            "reason": reason,
            "ema9": round(ema9, 8),
            "ema21": round(ema21, 8),
            "ema200": round(ema200, 8),
            "rsi14": round(rsi14, 2)
        }

    return {
        "signal": "WAIT",
        "reason": "Indicadores indisponíveis."
    }


# ==========================================
# ANÁLISE BINANCE
# ==========================================

def scan_market():

    global last_scan
    global last_results

    results = []

    for symbol in SYMBOLS:

        symbol = symbol.strip()

        try:

            candles = exchange.fetch_ohlcv(
                symbol,
                timeframe=TIMEFRAME,
                limit=250
            )

            closes = [
                float(candle[4])
                for candle in candles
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
                }
            })

        except Exception as error:

            results.append({
                "symbol": symbol,
                "signal": "ERROR",
                "reason": str(error)
            })

    last_results = results

    last_scan = datetime.now(
        timezone.utc
    ).isoformat()

    return results


# ==========================================
# PAINEL VISUAL
# ==========================================

HTML = """
<!DOCTYPE html>
<html lang="pt-BR">

<head>

<meta charset="UTF-8">

<meta name="viewport"
content="width=device-width, initial-scale=1">

<meta name="theme-color" content="#101827">

<title>Binance AutoTrader IA</title>

<style>

* {
    box-sizing: border-box;
}

body {
    margin: 0;
    padding: 20px;
    background: #0b1220;
    color: white;
    font-family: Arial, sans-serif;
}

main {
    max-width: 900px;
    margin: auto;
}

h1 {
    color: #f0b90b;
}

.notice {
    background: #332a16;
    padding: 15px;
    border-radius: 12px;
    margin: 20px 0;
    line-height: 1.5;
}

button {
    padding: 13px 18px;
    margin: 5px;
    border: 0;
    border-radius: 9px;
    font-weight: bold;
    background: #f0b90b;
    color: black;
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
    padding: 16px;
    border-radius: 12px;
    border: 1px solid #26364d;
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
Inteligência de análise de criptomoedas
</p>

<div class="notice">

<strong>PROTEÇÃO ATIVA</strong><br>

Modo de análise. Nenhuma ordem real será enviada.
Seu capital permanece fora deste sistema.

</div>

<button onclick="scan()">
ANALISAR MERCADO
</button>

<button class="secondary" onclick="start()">
INICIAR MONITORAMENTO
</button>

<button class="secondary" onclick="stop()">
PAUSAR
</button>

<h2>Ativos monitorados</h2>

<div id="cards" class="grid">

<div class="card">
Aguardando análise...
</div>

</div>

<h3>Status do sistema</h3>

<div id="status" class="card small">
Inicializando...
</div>

<p id="updated" class="small"></p>

</main>

<script>

async function request(path, method="GET") {

    const response = await fetch(path, {
        method: method
    });

    const data = await response.json();

    if (!response.ok) {
        throw new Error(data.detail || "Erro");
    }

    return data;
}

function price(value) {

    if (value === null || value === undefined) {
        return "—";
    }

    return Number(value).toLocaleString("pt-BR", {
        maximumFractionDigits: 8
    });
}

function render(results) {

    const cards = document.getElementById("cards");

    cards.innerHTML = results.map(item => {

        const buy = item.signal === "BUY_SETUP";

        return `

        <div class="card">

            <strong>${item.symbol}</strong>

            <div class="price">
                ${price(item.price)} USDT
            </div>

            <div class="${buy ? "buy" : "wait"}">
                ${
                    buy
                    ? "POSSÍVEL SETUP"
                    : item.signal === "ERROR"
                    ? "ERRO"
                    : "AGUARDAR"
                }
            </div>

            <p class="small">
                ${item.reason}
            </p>

            <p class="small">
                Variação 24h:
                ${price(item.change_24h)}%
            </p>

        </div>

        `;

    }).join("");
}

async function scan() {

    const status = document.getElementById("status");

    status.textContent = "Consultando mercado...";

    try {

        const data = await request(
            "/api/scan",
            "POST"
        );

        render(data.results);

        document.getElementById("updated").textContent =
            "Última análise: " +
            new Date(data.last_scan).toLocaleString("pt-BR");

        status.textContent =
            "Análise concluída. Ordens reais desativadas.";

    } catch (error) {

        status.textContent = error.message;

    }
}

async function start() {

    try {

        const data = await request(
            "/api/start",
            "POST"
        );

        document.getElementById("status").textContent =
            data.message;

    } catch (error) {

        document.getElementById("status").textContent =
            error.message;

    }
}

async function stop() {

    try {

        const data = await request(
            "/api/stop",
            "POST"
        );

        document.getElementById("status").textContent =
            data.message;

    } catch (error) {

        document.getElementById("status").textContent =
            error.message;

    }
}

request("/api/status")
.then(data => {

    document.getElementById("status").textContent =
        data.message;

});

</script>

</body>
</html>
"""


# ==========================================
# ROTAS DO SISTEMA
# ==========================================

@app.get("/", response_class=HTMLResponse)
def home():
    return HTML


@app.get("/api/health")
def health():

    return {
        "status": "online",
        "mode": APP_MODE,
        "orders_enabled": ORDERS_ENABLED
    }


@app.get("/api/status")
def status():

    return {
        "running": running,
        "mode": APP_MODE,
        "last_scan": last_scan,
        "results": last_results,
        "orders_enabled": ORDERS_ENABLED,
        "message": "Execução de ordens bloqueada."
    }


@app.post("/api/scan")
def scan():

    return {
        "results": scan_market(),
        "last_scan": last_scan
    }


@app.post("/api/start")
def start():

    global running

    running = True

    return {
        "running": True,
        "message": "Monitoramento visual ativado."
    }


@app.post("/api/stop")
def stop():

    global running

    running = False

    return {
        "running": False,
        "message": "Monitoramento pausado."
    }
