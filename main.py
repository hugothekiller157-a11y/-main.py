
import os
import time
import asyncio
from datetime import datetime, timezone
from typing import Optional

import ccxt
from fastapi import FastAPI, Header, HTTPException
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.middleware.cors import CORSMiddleware


# =========================================================
# AUTOTRADER IA — KRAKEN SPOT
# Versão 4.2.0
# =========================================================

APP_NAME = "AutoTrader IA"
APP_VERSION = "4.2.0"

EXCHANGE_ID = "kraken"
QUOTE_CURRENCY = "USD"
TIMEFRAME = "15m"

ASSETS = ["BTC", "ETH", "ADA", "SOL"]

# Segurança: ordens reais permanecem desativadas.
ORDERS_ENABLED = False

API_KEY = os.getenv("KRAKEN_API_KEY", "")
API_SECRET = os.getenv("KRAKEN_API_SECRET", "")
ACCESS_TOKEN = os.getenv("AUTOTRADER_ACCESS_TOKEN", "")

SCAN_INTERVAL = 60

app = FastAPI(
    title=APP_NAME,
    version=APP_VERSION,
    description="Analisador de mercado Kraken Spot"
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)

exchange = ccxt.kraken({
    "enableRateLimit": True,
    "timeout": 20000,
})

running = False
last_scan = None
last_results = []
exchange_markets_loaded = False


# =========================================================
# FUNÇÕES AUXILIARES
# =========================================================

def utc_now():
    return datetime.now(timezone.utc).isoformat()


def load_exchange_markets():
    global exchange_markets_loaded

    if not exchange_markets_loaded:
        exchange.load_markets()
        exchange_markets_loaded = True

    return exchange.markets


def get_supported_markets():
    markets = load_exchange_markets()
    supported = {}

    for asset in ASSETS:
        symbol = f"{asset}/{QUOTE_CURRENCY}"
        market = markets.get(symbol)

        if (
            market
            and market.get("spot")
            and market.get("active", True)
        ):
            supported[asset] = symbol
        else:
            supported[asset] = None

    return supported


def calculate_ema(values, period):
    if len(values) < period:
        return None

    multiplier = 2 / (period + 1)
    ema = sum(values[:period]) / period

    for value in values[period:]:
        ema = (value - ema) * multiplier + ema

    return ema


def calculate_rsi(values, period=14):
    if len(values) <= period:
        return None

    gains = []
    losses = []

    for i in range(1, len(values)):
        change = values[i] - values[i - 1]
        gains.append(max(change, 0))
        losses.append(abs(min(change, 0)))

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


def analyze_candles(candles):
    # Descarta o candle mais recente, que pode estar incompleto.
    if len(candles) < 205:
        raise ValueError("Histórico insuficiente para análise.")

    closed_candles = candles[:-1]
    closes = [float(candle[4]) for candle in closed_candles]

    ema9 = calculate_ema(closes, 9)
    ema21 = calculate_ema(closes, 21)
    ema200 = calculate_ema(closes, 200)
    rsi = calculate_rsi(closes, 14)

    price = closes[-1]

    if None in (ema9, ema21, ema200, rsi):
        raise ValueError("Não foi possível calcular os indicadores.")

    signal = "AGUARDAR"
    reason = "Sem confirmação suficiente."

    if ema9 > ema21 and price > ema200 and 50 <= rsi < 70:
        signal = "COMPRA"
        reason = "Tendência positiva com RSI favorável."

    elif ema9 < ema21 and price < ema200 and 30 < rsi <= 50:
        signal = "VENDA"
        reason = "Tendência negativa com RSI favorável."

    elif rsi >= 70:
        reason = "RSI elevado. Possível sobrecompra."

    elif rsi <= 30:
        reason = "RSI baixo. Possível sobrevenda."

    return {
        "price": price,
        "ema9": ema9,
        "ema21": ema21,
        "ema200": ema200,
        "rsi14": rsi,
        "signal": signal,
        "reason": reason,
        "candle": TIMEFRAME,
    }


# =========================================================
# ANÁLISE DOS MERCADOS
# =========================================================

async def scan_markets():
    global last_scan, last_results

    supported = get_supported_markets()
    results = []

    for asset, symbol in supported.items():
        if not symbol:
            results.append({
                "asset": asset,
                "symbol": f"{asset}/{QUOTE_CURRENCY}",
                "signal": "INDISPONIVEL",
                "reason": "Par Spot não encontrado ou inativo na Kraken.",
            })
            continue

        try:
            candles = exchange.fetch_ohlcv(
                symbol,
                timeframe=TIMEFRAME,
                limit=220
            )

            analysis = analyze_candles(candles)

            results.append({
                "asset": asset,
                "symbol": symbol,
                **analysis,
                "status": "OK",
            })

        except Exception as error:
            results.append({
                "asset": asset,
                "symbol": symbol,
                "signal": "ERROR",
                "reason": str(error)[:300],
                "status": "ERROR",
            })

        await asyncio.sleep(1)

    last_scan = utc_now()
    last_results = results

    return results


# =========================================================
# ROTAS DA API
# =========================================================

@app.get("/")
async def home():
    return HTMLResponse(HTML_PAGE)


@app.get("/api/health")
async def health():
    return {
        "status": "online",
        "app": APP_NAME,
        "version": APP_VERSION,
        "exchange": EXCHANGE_ID,
        "quote_currency": QUOTE_CURRENCY,
        "time": utc_now(),
    }


@app.get("/api/status")
async def status():
    return {
        "app": APP_NAME,
        "version": APP_VERSION,
        "exchange": "Kraken",
        "market_type": "Spot",
        "quote_currency": QUOTE_CURRENCY,
        "assets": ASSETS,
        "timeframe": TIMEFRAME,
        "running": running,
        "orders_enabled": ORDERS_ENABLED,
        "last_scan": last_scan,
        "markets_loaded": exchange_markets_loaded,
    }


@app.get("/api/markets")
async def markets():
    try:
        supported = get_supported_markets()

        return {
            "exchange": "Kraken",
            "quote_currency": QUOTE_CURRENCY,
            "markets": [
                {
                    "asset": asset,
                    "symbol": symbol,
                    "available": symbol is not None,
                }
                for asset, symbol in supported.items()
            ],
        }

    except Exception as error:
        raise HTTPException(
            status_code=503,
            detail=f"Erro ao consultar mercados: {str(error)[:300]}"
        )


@app.get("/api/scan")
async def scan():
    try:
        results = await scan_markets()

        return {
            "time": last_scan,
            "exchange": "Kraken",
            "quote_currency": QUOTE_CURRENCY,
            "timeframe": TIMEFRAME,
            "results": results,
        }

    except Exception as error:
        raise HTTPException(
            status_code=503,
            detail=f"Falha na análise: {str(error)[:300]}"
        )


@app.post("/api/start")
async def start():
    global running
    running = True

    return {
        "status": "started",
        "running": running,
        "message": "Monitoramento ativado. Nenhuma ordem será enviada.",
    }


@app.post("/api/stop")
async def stop():
    global running
    running = False

    return {
        "status": "stopped",
        "running": running,
        "message": "Monitoramento desativado.",
    }


# =========================================================
# CONSULTA DE SALDO DA CONTA KRAKEN
# =========================================================

@app.get("/api/account")
async def account(x_app_token: Optional[str] = Header(default=None)):
    if not ACCESS_TOKEN:
        raise HTTPException(
            status_code=503,
            detail="AUTOTRADER_ACCESS_TOKEN não configurado no servidor."
        )

    if not x_app_token or x_app_token != ACCESS_TOKEN:
        raise HTTPException(
            status_code=401,
            detail="Token de acesso inválido."
        )

    if not API_KEY or not API_SECRET:
        raise HTTPException(
            status_code=503,
            detail="Credenciais Kraken não configuradas."
        )

    try:
        private_exchange = ccxt.kraken({
            "apiKey": API_KEY,
            "secret": API_SECRET,
            "enableRateLimit": True,
            "timeout": 20000,
        })

        balance = private_exchange.fetch_balance()

        assets = ["USD", "BTC", "ETH", "ADA", "SOL"]

        balances = {}

        for asset in assets:
            item = balance.get(asset, {}) or {}

            balances[asset] = {
                "free": float(item.get("free") or 0),
                "used": float(item.get("used") or 0),
                "total": float(item.get("total") or 0),
            }

        return {
            "status": "success",
            "exchange": "Kraken",
            "balances": balances,
            "time": utc_now(),
        }

    except Exception as error:
        raise HTTPException(
            status_code=502,
            detail=f"Erro ao consultar conta: {str(error)[:300]}"
        )


# =========================================================
# ORDENS REAIS — BLOQUEADAS
# =========================================================

@app.post("/api/order")
async def order():
    if not ORDERS_ENABLED:
        raise HTTPException(
            status_code=403,
            detail=(
                "Envio de ordens reais desativado. "
                "Esta versão realiza apenas análise de mercado."
            )
        )

    raise HTTPException(
        status_code=501,
        detail="Módulo de execução ainda não implementado."
    )


# =========================================================
# PWA
# =========================================================

@app.get("/manifest.json")
async def manifest():
    return JSONResponse({
        "id": "/",
        "name": "AutoTrader IA",
        "short_name": "AutoTrader IA",
        "description": "Análise técnica de criptomoedas.",
        "start_url": "/",
        "scope": "/",
        "display": "standalone",
        "orientation": "portrait",
        "background_color": "#0b1220",
        "theme_color": "#101827",
        "icons": [
            {
                "src": "/icon.svg",
                "sizes": "any",
                "type": "image/svg+xml",
                "purpose": "any maskable",
            }
        ],
    })


@app.get("/icon.svg")
async def icon():
    return HTMLResponse(
        """<svg xmlns="http://www.w3.org/2000/svg"
        viewBox="0 0 512 512">
        <rect width="512" height="512" rx="110" fill="#101827"/>
        <path d="M100 350 L190 245 L260 300 L410 130"
        fill="none" stroke="#22c55e" stroke-width="30"
        stroke-linecap="round" stroke-linejoin="round"/>
        <path d="M330 130 H410 V210"
        fill="none" stroke="#22c55e" stroke-width="30"
        stroke-linecap="round"/>
        </svg>""",
        media_type="image/svg+xml",
    )


@app.get("/sw.js")
async def service_worker():
    return HTMLResponse(
        """
        self.addEventListener('install', event => {
            self.skipWaiting();
        });

        self.addEventListener('activate', event => {
            event.waitUntil(self.clients.claim());
        });

        self.addEventListener('fetch', event => {
            // As respostas da API não são armazenadas em cache.
        });
        """,
        media_type="application/javascript",
    )


# =========================================================
# INTERFACE MOBILE
# =========================================================

HTML_PAGE = """
<!DOCTYPE html>
<html lang="pt-BR">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<meta name="theme-color" content="#101827">
<link rel="manifest" href="/manifest.json">
<title>AutoTrader IA</title>

<style>
* { box-sizing: border-box; }

body {
    margin: 0;
    padding: 18px;
    background: #0b1220;
    color: #f1f5f9;
    font-family: Arial, sans-serif;
}

header {
    padding: 18px 0;
}

h1 {
    margin: 0;
    font-size: 25px;
}

.subtitle {
    color: #94a3b8;
    font-size: 13px;
    margin-top: 7px;
}

.card {
    background: #151f31;
    border: 1px solid #25334a;
    border-radius: 15px;
    padding: 17px;
    margin: 14px 0;
}

.status {
    color: #22c55e;
    font-weight: bold;
}

button {
    border: 0;
    border-radius: 10px;
    padding: 14px;
    margin: 5px 3px 5px 0;
    font-weight: bold;
    color: white;
    background: #2563eb;
    cursor: pointer;
}

.stop {
    background: #dc2626;
}

.refresh {
    background: #475569;
}

.asset {
    font-size: 18px;
    font-weight: bold;
}

.price {
    color: #cbd5e1;
    margin: 10px 0;
}

.signal {
    font-weight: bold;
    color: #22c55e;
}

.sell {
    color: #f87171;
}

.wait {
    color: #facc15;
}

.reason {
    color: #94a3b8;
    font-size: 13px;
    line-height: 1.5;
}

.small {
    font-size: 12px;
    color: #94a3b8;
}

footer {
    text-align: center;
    padding: 20px 0;
    color: #64748b;
    font-size: 12px;
}
</style>
</head>

<body>

<header>
    <h1>🤖 AutoTrader IA</h1>
    <div class="subtitle">
        Kraken Spot • Mercado em USD • Versão 4.2.0
    </div>
</header>

<div class="card">
    <div>Conexão: <span class="status" id="connection">Verificando...</span></div>
    <p>Mercado: Kraken Spot</p>
    <p>Cotação: USD</p>
    <p>Ativos: BTC, ETH, ADA e SOL</p>
    <p>Gráfico: 15 minutos</p>
    <p>Ordens reais: <span style="color:#facc15">Desativadas</span></p>

    <button onclick="scan()">ANALISAR MERCADO</button>
    <button onclick="startBot()">INICIAR</button>
    <button class="stop" onclick="stopBot()">PARAR</button>
</div>

<div class="card">
    <h3>📊 Análise dos ativos</h3>
    <div id="results">
        Clique em analisar mercado para começar.
    </div>
</div>

<div class="card">
    <h3>⚙️ Informações</h3>
    <div id="info" class="small">Carregando...</div>
</div>

<footer>
    AutoTrader IA v4.2.0<br>
    Ferramenta de análise. Não garante resultados financeiros.
</footer>

<script>
async function request(url, options = {}) {
    const response = await fetch(url, options);
    const data = await response.json();

    if (!response.ok) {
        throw new Error(data.detail || "Erro na solicitação.");
    }

    return data;
}

async function health() {
    try {
        const data = await request("/api/health");
        document.getElementById("connection").textContent =
            "ONLINE — " + data.exchange;
    } catch (error) {
        document.getElementById("connection").textContent =
            "ERRO DE CONEXÃO";
    }
}

async function scan() {
    const container = document.getElementById("results");
    container.innerHTML = "Consultando Kraken e calculando indicadores...";

    try {
        const data = await request("/api/scan");

        container.innerHTML = "";

        data.results.forEach(item => {
            const card = document.createElement("div");
            card.className = "card";

            const title = document.createElement("div");
            title.className = "asset";
            title.textContent = item.symbol || item.asset;

            const price = document.createElement("div");
            price.className = "price";
            price.textContent = item.price !== undefined
                ? "Preço: " + Number(item.price).toFixed(6) + " USD"
                : "Preço indisponível";

            const signal = document.createElement("div");
            signal.className = "signal";

            if (item.signal === "VENDA") {
                signal.className = "signal sell";
            } else if (item.signal !== "COMPRA") {
                signal.className = "signal wait";
            }

            signal.textContent = "Sinal: " + item.signal;

            const reason = document.createElement("div");
            reason.className = "reason";
            reason.textContent = item.reason || "";

            const indicators = document.createElement("div");
            indicators.className = "small";

            if (item.rsi14 !== undefined) {
                indicators.textContent =
                    "RSI: " + Number(item.rsi14).toFixed(2) +
                    " | EMA 9: " + Number(item.ema9).toFixed(6) +
                    " | EMA 21: " + Number(item.ema21).toFixed(6);
            }

            card.append(title, price, signal, reason, indicators);
            container.appendChild(card);
        });

        document.getElementById("info").textContent =
            "Última análise: " + data.time;

    } catch (error) {
        container.textContent = "Erro: " + error.message;
    }
}

async function startBot() {
    try {
        const data = await request("/api/start", {method: "POST"});
        alert(data.message);
    } catch (error) {
        alert(error.message);
    }
}

async function stopBot() {
    try {
        const data = await request("/api/stop", {method: "POST"});
        alert(data.message);
    } catch (error) {
        alert(error.message);
    }
}

health();

if ("serviceWorker" in navigator) {
    navigator.serviceWorker.register("/sw.js").catch(() => {});
}
</script>

</body>
</html>
"""
