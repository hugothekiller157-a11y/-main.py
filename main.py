
import asyncio
import hmac
import os
import struct
import zlib
from datetime import datetime, timezone

import ccxt
from fastapi import FastAPI, Header, HTTPException
from fastapi.responses import HTMLResponse, JSONResponse, Response


# ============================================================
# BINANCE AUTOTRADER IA - V4.0
# Kraken Spot | BRL | PWA Android
# Consulta pública de mercado + consulta privada de saldo
# ORDENS REAIS DESATIVADAS
# ============================================================

APP_NAME = "Binance AutoTrader IA"
APP_VERSION = "4.0.0"
EXCHANGE_NAME = "Kraken"

TIMEFRAME = os.getenv("TIMEFRAME", "15m")
POLL_SECONDS = max(60, int(os.getenv("POLL_SECONDS", "60")))
CANDLE_LIMIT = 250

# Pares pretendidos. A disponibilidade será verificada na Kraken.
SYMBOLS = [
    "BTC/BRL",
    "ETH/BRL",
    "ADA/BRL",
    "SOL/BRL",
]

# Segurança: nenhuma ordem pode ser enviada nesta versão.
ORDERS_ENABLED = False

# Token adicional para proteger a consulta privada da conta.
# Configure AUTOTRADER_ACCESS_TOKEN no Render.
APP_ACCESS_TOKEN = os.getenv("AUTOTRADER_ACCESS_TOKEN", "")

public_exchange = ccxt.kraken({
    "enableRateLimit": True,
    "timeout": 30000,
})

app = FastAPI(
    title=APP_NAME,
    version=APP_VERSION,
)

running = False
last_scan = None
last_results = []
last_error = None

scan_lock = asyncio.Lock()
monitor_task = None


# ============================================================
# CONEXÃO PRIVADA KRAKEN
# ============================================================

def create_private_exchange():
    api_key = os.getenv("KRAKEN_API_KEY")
    api_secret = os.getenv("KRAKEN_API_SECRET")

    if not api_key or not api_secret:
        return None

    return ccxt.kraken({
        "apiKey": api_key,
        "secret": api_secret,
        "enableRateLimit": True,
        "timeout": 30000,
    })


def verify_app_token(provided_token):
    if not APP_ACCESS_TOKEN:
        raise HTTPException(
            status_code=503,
            detail="AUTOTRADER_ACCESS_TOKEN não configurado no Render.",
        )

    if not provided_token or not hmac.compare_digest(
        provided_token,
        APP_ACCESS_TOKEN,
    ):
        raise HTTPException(
            status_code=401,
            detail="Código de acesso inválido.",
        )


# ============================================================
# INDICADORES TÉCNICOS
# ============================================================

def ema(values, period):
    if len(values) < period:
        return None

    result = sum(values[:period]) / period
    alpha = 2 / (period + 1)

    for value in values[period:]:
        result = value * alpha + result * (1 - alpha)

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

    if avg_gain == 0:
        return 0.0

    rs = avg_gain / avg_loss
    return 100 - (100 / (1 + rs))


def analyze(closes):
    if len(closes) < 205:
        return {
            "signal": "WAIT",
            "reason": "Histórico insuficiente para os indicadores.",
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
            "reason": "Não foi possível calcular os indicadores.",
        }

    if (
        ema9 > ema21
        and price > ema200
        and 45 <= rsi14 <= 68
    ):
        signal = "BUY_SETUP"
        reason = (
            "Possível configuração técnica favorável. "
            "Não representa recomendação nem ordem de compra."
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
        "rsi14": round(rsi14, 2),
    }


# ============================================================
# MERCADOS DISPONÍVEIS
# ============================================================

def load_kraken_markets():
    return public_exchange.load_markets()


def get_market_information():
    markets = load_kraken_markets()
    result = []

    for symbol in SYMBOLS:
        market = markets.get(symbol)

        if not market:
            result.append({
                "symbol": symbol,
                "available": False,
                "reason": "Par não encontrado na lista de mercados CCXT.",
            })
            continue

        limits = market.get("limits") or {}
        precision = market.get("precision") or {}
        amount_limits = limits.get("amount") or {}
        cost_limits = limits.get("cost") or {}

        result.append({
            "symbol": symbol,
            "available": market.get("active") is not False,
            "base": market.get("base"),
            "quote": market.get("quote"),
            "minimum_amount": amount_limits.get("min"),
            "maximum_amount": amount_limits.get("max"),
            "minimum_cost": cost_limits.get("min"),
            "amount_precision": precision.get("amount"),
            "price_precision": precision.get("price"),
        })

    return result


# ============================================================
# ANÁLISE DE MERCADO
# ============================================================

def scan_market():
    global last_scan, last_results, last_error

    results = []

    try:
        markets = load_kraken_markets()
    except Exception as error:
        last_error = "Falha ao carregar mercados da Kraken."
        raise RuntimeError(last_error) from error

    for symbol in SYMBOLS:
        try:
            market = markets.get(symbol)

            if not market or market.get("active") is False:
                raise ValueError(
                    "Par BRL indisponível ou inativo na Kraken: " + symbol
                )

            candles = public_exchange.fetch_ohlcv(
                symbol,
                timeframe=TIMEFRAME,
                limit=CANDLE_LIMIT,
            )

            if not candles or len(candles) < 206:
                raise ValueError(
                    "Histórico insuficiente de candles para " + symbol
                )

            # Ignora o candle mais recente, que pode estar aberto.
            closed_candles = candles[:-1]

            closes = [
                float(candle[4])
                for candle in closed_candles
            ]

            ticker = public_exchange.fetch_ticker(symbol)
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
                "quote_currency": "BRL",
                "source": EXCHANGE_NAME,
            })

        except Exception as error:
            results.append({
                "symbol": symbol,
                "price": None,
                "change_24h": None,
                "signal": "ERROR",
                "reason": str(error),
                "indicators": {},
                "quote_currency": "BRL",
                "source": EXCHANGE_NAME,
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


# ============================================================
# MONITORAMENTO
# ============================================================

async def monitoring_loop():
    global running, last_error

    try:
        while running:
            try:
                await safe_scan()
            except Exception as error:
                last_error = str(error)

            if not running:
                break

            await asyncio.sleep(POLL_SECONDS)

    except asyncio.CancelledError:
        raise


# ============================================================
# ÍCONES PNG DO PWA
# ============================================================

def make_icon_png(size):
    pixels = bytearray(size * size * 4)

    background = (16, 24, 39, 255)
    gold = (240, 185, 11, 255)
    white = (255, 255, 255, 255)

    for i in range(0, len(pixels), 4):
        pixels[i:i + 4] = bytes(background)

    def set_pixel(x, y, color):
        if 0 <= x < size and 0 <= y < size:
            pos = (y * size + x) * 4
            pixels[pos:pos + 4] = bytes(color)

    def circle(cx, cy, radius, color):
        r2 = radius * radius

        for y in range(
            max(0, cy - radius),
            min(size, cy + radius + 1),
        ):
            for x in range(
                max(0, cx - radius),
                min(size, cx + radius + 1),
            ):
                if (x - cx) ** 2 + (y - cy) ** 2 <= r2:
                    set_pixel(x, y, color)

    def line(x1, y1, x2, y2, thickness, color):
        steps = max(abs(x2 - x1), abs(y2 - y1), 1)
        radius = max(1, thickness // 2)

        for step in range(steps + 1):
            x = round(x1 + (x2 - x1) * step / steps)
            y = round(y1 + (y2 - y1) * step / steps)
            circle(x, y, radius, color)

    p = size / 512

    points = [
        (100, 350),
        (190, 250),
        (260, 300),
        (390, 140),
    ]

    for a, b in zip(points, points[1:]):
        line(
            round(a[0] * p),
            round(a[1] * p),
            round(b[0] * p),
            round(b[1] * p),
            max(5, round(28 * p)),
            gold,
        )

    line(
        round(325 * p),
        round(140 * p),
        round(390 * p),
        round(140 * p),
        max(5, round(28 * p)),
        gold,
    )

    line(
        round(390 * p),
        round(140 * p),
        round(390 * p),
        round(205 * p),
        max(5, round(28 * p)),
        gold,
    )

    for x, y in points[1:3]:
        circle(
            round(x * p),
            round(y * p),
            max(3, round(16 * p)),
            white,
        )

    raw = b"".join(
        b"\x00" + bytes(
            pixels[y * size * 4:(y + 1) * size * 4]
        )
        for y in range(size)
    )

    def chunk(kind, data):
        body = kind + data
        return (
            struct.pack(">I", len(data))
            + body
            + struct.pack(">I", zlib.crc32(body) & 0xffffffff)
        )

    png = b"\x89PNG\r\n\x1a\n"
    png += chunk(
        b"IHDR",
        struct.pack(">2I5B", size, size, 8, 6, 0, 0, 0),
    )
    png += chunk(b"IDAT", zlib.compress(raw))
    png += chunk(b"IEND", b"")

    return png


ICON_192 = make_icon_png(192)
ICON_512 = make_icon_png(512)


# ============================================================
# PWA MANIFEST E ÍCONES
# ============================================================

@app.get("/manifest.webmanifest")
async def manifest():
    return JSONResponse({
        "id": "/",
        "name": APP_NAME,
        "short_name": "AutoTrader IA",
        "description": "Análise de criptomoedas pela Kraken.",
        "start_url": "/",
        "scope": "/",
        "display": "standalone",
        "orientation": "portrait",
        "background_color": "#0b1220",
        "theme_color": "#101827",
        "icons": [
            {
                "src": "/icon-192.png",
                "sizes": "192x192",
                "type": "image/png",
                "purpose": "any",
            },
            {
                "src": "/icon-512.png",
                "sizes": "512x512",
                "type": "image/png",
                "purpose": "any maskable",
            },
        ],
    })


@app.get("/icon-192.png")
async def icon_192():
    return Response(
        content=ICON_192,
        media_type="image/png",
        headers={"Cache-Control": "public, max-age=86400"},
    )


@app.get("/icon-512.png")
async def icon_512():
    return Response(
        content=ICON_512,
        media_type="image/png",
        headers={"Cache-Control": "public, max-age=86400"},
    )


# ============================================================
# SERVICE WORKER
# ============================================================

@app.get("/sw.js")
async def service_worker():
    js = """
const CACHE = "autotrader-ia-v4";
const FILES = [
    "/",
    "/manifest.webmanifest",
    "/icon-192.png",
    "/icon-512.png"
];

self.addEventListener("install", event => {
    event.waitUntil(
        caches.open(CACHE).then(cache => cache.addAll(FILES))
    );
    self.skipWaiting();
});

self.addEventListener("activate", event => {
    event.waitUntil(
        caches.keys().then(keys =>
            Promise.all(
                keys.filter(key => key !== CACHE)
                    .map(key => caches.delete(key))
            )
        )
    );
    self.clients.claim();
});

self.addEventListener("fetch", event => {
    const request = event.request;
    const url = new URL(request.url);

    if (
        request.method !== "GET" ||
        url.origin !== self.location.origin ||
        url.pathname.startsWith("/api/")
    ) {
        return;
    }

    event.respondWith(
        fetch(request).then(response => {
            if (response.ok) {
                const copy = response.clone();
                caches.open(CACHE).then(cache => {
                    cache.put(request, copy);
                });
            }
            return response;
        }).catch(async () => {
            const cached = await caches.match(request);
            if (cached) return cached;
            return caches.match("/");
        })
    );
});
"""

    return Response(
        content=js,
        media_type="application/javascript",
        headers={"Cache-Control": "no-cache"},
    )


# ============================================================
# PAINEL WEB / ANDROID
# ============================================================

HTML = r"""
<!DOCTYPE html>
<html lang="pt-BR">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1, viewport-fit=cover">

<meta name="theme-color" content="#101827">
<meta name="mobile-web-app-capable" content="yes">
<meta name="apple-mobile-web-app-capable" content="yes">
<meta name="apple-mobile-web-app-status-bar-style" content="black-translucent">

<link rel="manifest" href="/manifest.webmanifest">
<link rel="icon" href="/icon-192.png" type="image/png">
<link rel="apple-touch-icon" href="/icon-192.png">

<title>Binance AutoTrader IA</title>

<style>
:root {
    color-scheme: dark;
    --gold: #f0b90b;
    --bg: #0b1220;
    --panel: #131f31;
    --border: #26364d;
    --muted: #aab8cc;
}

* { box-sizing: border-box; }

body {
    margin: 0;
    padding: 16px;
    padding-bottom: 35px;
    background: var(--bg);
    color: white;
    font-family: Arial, sans-serif;
}

main {
    width: 100%;
    max-width: 900px;
    margin: auto;
}

header {
    display: flex;
    align-items: center;
    gap: 12px;
    margin: 8px 0 18px;
}

.logo {
    width: 52px;
    height: 52px;
    border-radius: 14px;
}

h1 {
    color: var(--gold);
    font-size: 23px;
    margin: 0;
}

.subtitle {
    margin: 5px 0 0;
    color: var(--muted);
    font-size: 13px;
}

.notice {
    background: #332a16;
    border: 1px solid #705a24;
    padding: 15px;
    border-radius: 12px;
    margin: 18px 0;
    line-height: 1.5;
    font-size: 14px;
}

.card {
    background: var(--panel);
    border: 1px solid var(--border);
    border-radius: 12px;
    padding: 16px;
    overflow-wrap: anywhere;
}

.grid {
    display: grid;
    grid-template-columns: repeat(auto-fit, minmax(220px, 1fr));
    gap: 12px;
    margin-top: 15px;
}

.actions {
    display: grid;
    grid-template-columns: 1fr 1fr;
    gap: 9px;
}

button {
    width: 100%;
    border: 0;
    border-radius: 10px;
    padding: 14px 10px;
    font-size: 13px;
    font-weight: bold;
    background: var(--gold);
    color: #111;
    cursor: pointer;
    min-height: 46px;
}

button:disabled {
    opacity: .55;
    cursor: wait;
}

.secondary {
    background: #26364d;
    color: white;
}

.install {
    display: none;
    margin-top: 10px;
    background: #65e6a5;
}

input {
    width: 100%;
    padding: 13px;
    border-radius: 9px;
    border: 1px solid var(--border);
    background: #0b1220;
    color: white;
    margin: 8px 0;
    font-size: 15px;
}

.price {
    font-size: 22px;
    font-weight: bold;
    margin: 12px 0;
}

.buy { color: #65e6a5; font-weight: bold; }
.wait { color: #ffdf91; font-weight: bold; }
.error { color: #ff7777; font-weight: bold; }

.small {
    color: var(--muted);
    font-size: 13px;
    line-height: 1.5;
    overflow-wrap: anywhere;
}

footer {
    color: var(--muted);
    text-align: center;
    font-size: 11px;
    margin-top: 25px;
}

h2, h3 { margin-top: 25px; }

@media (max-width: 430px) {
    body { padding: 13px; }
    h1 { font-size: 20px; }
    .actions { grid-template-columns: 1fr; }
    .price { font-size: 20px; }
}
</style>
</head>

<body>
<main>

<header>
    <img class="logo" src="/icon-192.png" alt="Ícone do aplicativo">
    <div>
        <h1>Binance AutoTrader IA</h1>
        <p class="subtitle">Kraken Spot • Versão 4.0 • BRL</p>
    </div>
</header>

<div class="notice">
    <strong>PROTEÇÃO ATIVA</strong><br>
    Esta versão consulta mercados e saldo privado.
    Compras e vendas reais permanecem desativadas.
</div>

<div class="actions">
    <button id="scanBtn" onclick="scan()">ANALISAR MERCADO</button>
    <button class="secondary" onclick="loadMarkets()">VERIFICAR PARES BRL</button>
    <button class="secondary" onclick="start()">INICIAR MONITORAMENTO</button>
    <button class="secondary" onclick="stop()">PAUSAR MONITORAMENTO</button>
</div>

<button class="install" id="installBtn" onclick="installApp()">
    INSTALAR APLICATIVO
</button>

<h2>Conta Kraken</h2>
<div class="card">
    <p class="small">
        Para consultar seu saldo, informe o código de acesso configurado
        no Render. Ele será mantido somente na memória desta página.
    </p>
    <input
        id="accessToken"
        type="password"
        autocomplete="off"
        placeholder="Código de acesso do aplicativo"
    >
    <button class="secondary" onclick="loadAccount()">
        CONSULTAR SALDO REAL
    </button>
    <div id="accountResult" class="small">
        Saldo ainda não consultado.
    </div>
</div>

<h2>Pares BRL</h2>
<div id="markets" class="grid">
    <div class="card">Aguardando verificação...</div>
</div>

<h2>Ativos monitorados</h2>
<div id="cards" class="grid">
    <div class="card">Aguardando análise...</div>
</div>

<h3>Status do sistema</h3>
<div id="status" class="card small">
    Conectando...
</div>

<p id="updated" class="small"></p>

<footer>
    Binance AutoTrader IA • Kraken Spot<br>
    Ferramenta experimental de análise. Não garante resultados financeiros.
</footer>

</main>

<script>
let installPrompt = null;

const installButton = document.getElementById("installBtn");

window.addEventListener("beforeinstallprompt", event => {
    event.preventDefault();
    installPrompt = event;
    installButton.style.display = "block";
});

window.addEventListener("appinstalled", () => {
    installPrompt = null;
    installButton.style.display = "none";
    setStatus("Aplicativo instalado no dispositivo.");
});

async function installApp() {
    if (!installPrompt) {
        setStatus("Use o menu do Chrome e escolha Instalar app ou Adicionar à tela inicial.");
        return;
    }

    installPrompt.prompt();
    await installPrompt.userChoice;
    installPrompt = null;
    installButton.style.display = "none";
}

async function request(path, method = "GET", headers = {}) {
    const response = await fetch(path, {
        method,
        headers: {
            "Accept": "application/json",
            ...headers
        }
    });

    let data;

    try {
        data = await response.json();
    } catch {
        throw new Error("Resposta inválida do servidor.");
    }

    if (!response.ok) {
        throw new Error(data.detail || "Erro na consulta.");
    }

    return data;
}

function setStatus(message) {
    document.getElementById("status").textContent = message;
}

function formatNumber(value, digits = 8) {
    if (value === null || value === undefined || !Number.isFinite(Number(value))) {
        return "—";
    }

    return Number(value).toLocaleString("pt-BR", {
        maximumFractionDigits: digits
    });
}

function formatBRL(value) {
    if (value === null || value === undefined || !Number.isFinite(Number(value))) {
        return "—";
    }

    return Number(value).toLocaleString("pt-BR", {
        style: "currency",
        currency: "BRL"
    });
}

function makeElement(tag, className, text) {
    const element = document.createElement(tag);
    element.className = className || "";
    element.textContent = text || "";
    return element;
}

function render(results) {
    const cards = document.getElementById("cards");
    cards.replaceChildren();

    for (const item of results) {
        const card = makeElement("div", "card", "");

        card.appendChild(
            makeElement("strong", "", item.symbol || "Ativo")
        );

        card.appendChild(
            makeElement("div", "price", formatBRL(item.price))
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

        card.appendChild(makeElement("div", signalClass, signalText));
        card.appendChild(makeElement("p", "small", item.reason || ""));

        if (item.change_24h !== null && item.change_24h !== undefined) {
            const change = Number(item.change_24h);
            const changeText = Number.isFinite(change)
                ? change.toLocaleString("pt-BR", {maximumFractionDigits: 2}) + "%"
                : "—";

            card.appendChild(
                makeElement("p", "small", "Variação 24h: " + changeText)
            );
        }

        if (item.indicators) {
            const indicators = item.indicators;

            card.appendChild(
                makeElement(
                    "p",
                    "small",
                    "EMA 9: " + formatNumber(indicators.ema9) +
                    " | EMA 21: " + formatNumber(indicators.ema21)
                )
            );

            card.appendChild(
                makeElement(
                    "p",
                    "small",
                    "EMA 200: " + formatNumber(indicators.ema200) +
                    " | RSI: " + formatNumber(indicators.rsi14, 2)
                )
            );
        }

        card.appendChild(makeElement("p", "small", "Fonte: Kraken"));
        cards.appendChild(card);
    }
}

async function scan() {
    const button = document.getElementById("scanBtn");
    button.disabled = true;
    button.textContent = "ANALISANDO...";
    setStatus("Consultando dados públicos da Kraken...");

    try {
        const data = await request("/api/scan", "POST");
        render(data.results || []);

        if (data.last_scan) {
            document.getElementById("updated").textContent =
                "Última análise: " +
                new Date(data.last_scan).toLocaleString("pt-BR");
        }

        const errors = (data.results || []).filter(
            item => item.signal === "ERROR"
        ).length;

        setStatus(
            errors
                ? "Análise concluída com " + errors + " ativo(s) com erro."
                : "Análise concluída. Ordens reais desativadas."
        );

    } catch (error) {
        setStatus(error.message);
    } finally {
        button.disabled = false;
        button.textContent = "ANALISAR MERCADO";
    }
}

async function loadMarkets() {
    const container = document.getElementById("markets");
    container.replaceChildren(makeElement("div", "card", "Consultando mercados..."));

    try {
        const data = await request("/api/markets");
        container.replaceChildren();

        for (const market of data.markets || []) {
            const card = makeElement("div", "card", "");
            card.appendChild(makeElement("strong", "", market.symbol));

            card.appendChild(
                makeElement(
                    market.available ? "p" : "p",
                    market.available ? "buy" : "error",
                    market.available ? "Disponível" : "Indisponível"
                )
            );

            if (market.minimum_amount !== null && market.minimum_amount !== undefined) {
                card.appendChild(
                    makeElement("p", "small", "Mínimo em quantidade: " + market.minimum_amount)
                );
            }

            if (market.minimum_cost !== null && market.minimum_cost !== undefined) {
                card.appendChild(
                    makeElement("p", "small", "Mínimo em valor: " + market.minimum_cost)
                );
            }

            container.appendChild(card);
        }

        setStatus("Consulta de mercados concluída. Nenhuma ordem foi enviada.");

    } catch (error) {
        container.replaceChildren(makeElement("div", "card error", error.message));
        setStatus(error.message);
    }
}

async function loadAccount() {
    const token = document.getElementById("accessToken").value.trim();
    const result = document.getElementById("accountResult");

    if (!token) {
        result.textContent = "Informe o código de acesso configurado no Render.";
        return;
    }

    result.textContent = "Consultando conta Kraken...";

    try {
        const data = await request(
            "/api/account",
            "GET",
            {"X-App-Token": token}
        );

        result.replaceChildren(
            makeElement("p", "buy", "Conta Kraken conectada.")
        );

        for (const asset of data.assets || []) {
            const line = makeElement(
                "p",
                "small",
                asset.currency +
                " | Disponível: " + formatNumber(asset.free) +
                " | Em uso: " + formatNumber(asset.used) +
                " | Total: " + formatNumber(asset.total)
            );
            result.appendChild(line);
        }

        result.appendChild(
            makeElement("p", "small", "Consulta somente leitura. Ordens desativadas.")
        );

    } catch (error) {
        result.textContent = error.message;
    }
}

async function start() {
    try {
        const data = await request("/api/start", "POST");
        setStatus(data.message);
    } catch (error) {
        setStatus(error.message);
    }
}

async function stop() {
    try {
        const data = await request("/api/stop", "POST");
        setStatus(data.message);
    } catch (error) {
        setStatus(error.message);
    }
}

async function refreshStatus() {
    try {
        const data = await request("/api/status");

        if (data.results && data.results.length) {
            render(data.results);
        }

        setStatus(
            data.running
                ? "Monitoramento ativo. Ordens reais desativadas."
                : "Sistema online. Monitoramento pausado."
        );

        if (data.last_scan) {
            document.getElementById("updated").textContent =
                "Última análise: " +
                new Date(data.last_scan).toLocaleString("pt-BR");
        }

    } catch (error) {
        setStatus(error.message);
    }
}

if ("serviceWorker" in navigator) {
    window.addEventListener("load", () => {
        navigator.serviceWorker.register("/sw.js")
            .catch(error => console.error("Erro no Service Worker:", error));
    });
}

refreshStatus();
loadMarkets();
setInterval(refreshStatus, 20000);
</script>

</body>
</html>
"""


# ============================================================
# ROTAS PRINCIPAIS
# ============================================================

@app.get("/", response_class=HTMLResponse)
async def home():
    return HTML


@app.get("/api/health")
async def health():
    return {
        "status": "online",
        "application": APP_NAME,
        "version": APP_VERSION,
        "data_source": EXCHANGE_NAME,
        "quote_currency": "BRL",
        "pwa_enabled": True,
        "private_api_configured": bool(
            os.getenv("KRAKEN_API_KEY")
            and os.getenv("KRAKEN_API_SECRET")
        ),
        "app_access_token_configured": bool(APP_ACCESS_TOKEN),
        "orders_enabled": ORDERS_ENABLED,
    }


@app.get("/api/status")
async def status():
    return {
        "running": running,
        "mode": "market_data_and_private_balance_read_only",
        "exchange": EXCHANGE_NAME,
        "symbols": SYMBOLS,
        "timeframe": TIMEFRAME,
        "poll_seconds": POLL_SECONDS,
        "last_scan": last_scan,
        "results": last_results,
        "error": last_error,
        "orders_enabled": ORDERS_ENABLED,
        "message": (
            "Dados públicos e consulta privada de saldo. "
            "Envio de ordens desativado."
        ),
    }


@app.get("/api/markets")
async def markets():
    try:
        result = await asyncio.to_thread(get_market_information)

        return {
            "exchange": EXCHANGE_NAME,
            "quote_currency": "BRL",
            "markets": result,
            "orders_enabled": ORDERS_ENABLED,
        }

    except Exception as error:
        raise HTTPException(
            status_code=502,
            detail="Falha ao consultar mercados da Kraken: " + str(error),
        )


@app.get("/api/account")
async def account(x_app_token: str = Header(default="")):
    verify_app_token(x_app_token)

    private_exchange = create_private_exchange()

    if private_exchange is None:
        raise HTTPException(
            status_code=503,
            detail="Configure KRAKEN_API_KEY e KRAKEN_API_SECRET no Render.",
        )

    try:
        balance = await asyncio.to_thread(
            private_exchange.fetch_balance
        )

        assets = []

        for currency in ["BRL", "BTC", "ETH", "ADA", "SOL"]:
            free = float((balance.get("free") or {}).get(currency) or 0)
            used = float((balance.get("used") or {}).get(currency) or 0)
            total = float((balance.get("total") or {}).get(currency) or 0)

            assets.append({
                "currency": currency,
                "free": free,
                "used": used,
                "total": total,
            })

        return {
            "connected": True,
            "exchange": EXCHANGE_NAME,
            "mode": "read_only",
            "assets": assets,
            "orders_enabled": False,
        }

    except Exception:
        # Não devolve detalhes internos ou credenciais ao navegador.
        raise HTTPException(
            status_code=502,
            detail=(
                "Não foi possível consultar a conta. "
                "Verifique as permissões da API e os logs privados do Render."
            ),
        )


@app.post("/api/scan")
async def scan():
    try:
        results = await safe_scan()

        return {
            "results": results,
            "last_scan": last_scan,
            "exchange": EXCHANGE_NAME,
            "quote_currency": "BRL",
            "orders_enabled": ORDERS_ENABLED,
        }

    except Exception as error:
        raise HTTPException(
            status_code=502,
            detail=str(error),
        )


@app.post("/api/start")
async def start():
    global running, monitor_task

    if running and monitor_task and not monitor_task.done():
        return {
            "running": True,
            "message": "Monitoramento já está ativo.",
        }

    running = True
    monitor_task = asyncio.create_task(monitoring_loop())

    return {
        "running": True,
        "message": "Monitoramento iniciado. Ordens reais continuam desativadas.",
    }


@app.post("/api/stop")
async def stop():
    global running, monitor_task

    running = False

    if monitor_task and not monitor_task.done():
        monitor_task.cancel()

    monitor_task = None

    return {
        "running": False,
        "message": "Monitoramento pausado.",
    }
