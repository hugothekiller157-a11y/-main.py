
import os
import time
import threading
import logging
from datetime import datetime, timezone

import ccxt
from fastapi import FastAPI, Header, HTTPException
from fastapi.responses import HTMLResponse, JSONResponse, Response

# =========================================================
# CONFIGURAÇÕES
# =========================================================

APP_NAME = "Binance AutoTrader IA"
APP_VERSION = "4.1.0"

EXCHANGE_ID = "kraken"
TIMEFRAME = os.getenv("TIMEFRAME", "15m")
POLL_SECONDS = int(os.getenv("POLL_SECONDS", "60"))

KRAKEN_API_KEY = os.getenv("KRAKEN_API_KEY", "")
KRAKEN_API_SECRET = os.getenv("KRAKEN_API_SECRET", "")
AUTOTRADER_ACCESS_TOKEN = os.getenv("AUTOTRADER_ACCESS_TOKEN", "")

# Trava de segurança: esta versão NÃO envia ordens.
ORDERS_ENABLED = False

TARGET_ASSETS = ["BTC", "ETH", "ADA", "SOL"]
QUOTE_CURRENCY = "BRL"

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(APP_NAME)

app = FastAPI(title=APP_NAME, version=APP_VERSION)

state_lock = threading.Lock()
worker_thread = None

state = {
    "running": False,
    "last_scan": None,
    "last_error": None,
    "results": [],
}


# =========================================================
# CONEXÃO COM A KRAKEN
# =========================================================

def public_exchange():
    return ccxt.kraken({
        "enableRateLimit": True,
        "timeout": 20000,
    })


def private_exchange():
    if not KRAKEN_API_KEY or not KRAKEN_API_SECRET:
        raise RuntimeError("Configure KRAKEN_API_KEY e KRAKEN_API_SECRET no Render.")

    return ccxt.kraken({
        "apiKey": KRAKEN_API_KEY,
        "secret": KRAKEN_API_SECRET,
        "enableRateLimit": True,
        "timeout": 20000,
    })


def get_supported_markets():
    exchange = public_exchange()
    markets = exchange.load_markets()

    supported = {}

    for asset in TARGET_ASSETS:
        found = None

        for symbol, market in markets.items():
            if (
                market.get("spot")
                and market.get("base") == asset
                and market.get("quote") == QUOTE_CURRENCY
                and market.get("active", True)
            ):
                found = {
                    "symbol": symbol,
                    "base": asset,
                    "quote": QUOTE_CURRENCY,
                    "active": market.get("active", True),
                    "minimum_amount": (market.get("limits") or {}).get("amount", {}).get("min"),
                    "minimum_cost": (market.get("limits") or {}).get("cost", {}).get("min"),
                    "precision": market.get("precision", {}),
                }
                break

        supported[asset] = found

    return supported


# =========================================================
# INDICADORES TÉCNICOS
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

    for i in range(1, len(values)):
        change = values[i] - values[i - 1]
        gains.append(max(change, 0))
        losses.append(max(-change, 0))

    average_gain = sum(gains[:period]) / period
    average_loss = sum(losses[:period]) / period

    for i in range(period, len(gains)):
        average_gain = ((average_gain * (period - 1)) + gains[i]) / period
        average_loss = ((average_loss * (period - 1)) + losses[i]) / period

    if average_loss == 0:
        return 100.0

    relative_strength = average_gain / average_loss
    return 100 - (100 / (1 + relative_strength))


def analyze_market(symbol):
    exchange = public_exchange()

    candles = exchange.fetch_ohlcv(
        symbol,
        timeframe=TIMEFRAME,
        limit=220
    )

    if not candles or len(candles) < 202:
        return {
            "symbol": symbol,
            "signal": "WAIT",
            "reason": "Dados insuficientes para análise."
        }

    # Ignora o candle atual, que ainda pode estar em formação.
    closed_candles = candles[:-1]
    closes = [float(candle[4]) for candle in closed_candles]

    ema9 = calculate_ema(closes, 9)
    ema21 = calculate_ema(closes, 21)
    ema200 = calculate_ema(closes, 200)
    rsi = calculate_rsi(closes, 14)

    if None in (ema9, ema21, ema200, rsi):
        return {
            "symbol": symbol,
            "signal": "WAIT",
            "reason": "Não foi possível calcular os indicadores."
        }

    last_price = closes[-1]

    if ema9 > ema21 and last_price > ema200 and 50 <= rsi <= 68:
        signal = "BUY_WATCH"
        reason = "Tendência positiva. Sinal para avaliação manual."
    elif ema9 < ema21 and last_price < ema200 and rsi < 50:
        signal = "SELL_WATCH"
        reason = "Tendência negativa. Sinal para avaliação manual."
    else:
        signal = "WAIT"
        reason = "Sem confirmação suficiente dos indicadores."

    return {
        "symbol": symbol,
        "price": last_price,
        "signal": signal,
        "reason": reason,
        "indicators": {
            "EMA9": round(ema9, 8),
            "EMA21": round(ema21, 8),
            "EMA200": round(ema200, 8),
            "RSI14": round(rsi, 2),
        },
        "timeframe": TIMEFRAME,
        "candle_time": datetime.fromtimestamp(
            closed_candles[-1][0] / 1000,
            tz=timezone.utc
        ).isoformat(),
    }


# =========================================================
# VARREDURA DO MERCADO
# =========================================================

def scan_all():
    results = []
    supported = get_supported_markets()

    for asset in TARGET_ASSETS:
        market = supported.get(asset)

        if not market:
            results.append({
                "symbol": f"{asset}/{QUOTE_CURRENCY}",
                "signal": "UNAVAILABLE",
                "reason": "Par Spot em BRL não encontrado na Kraken."
            })
            continue

        try:
            result = analyze_market(market["symbol"])
            result["minimum_amount"] = market["minimum_amount"]
            result["minimum_cost"] = market["minimum_cost"]
            results.append(result)

        except Exception as exc:
            logger.exception("Erro ao analisar %s", market["symbol"])
            results.append({
                "symbol": market["symbol"],
                "signal": "ERROR",
                "reason": str(exc)[:250]
            })

    with state_lock:
        state["results"] = results
        state["last_scan"] = datetime.now(timezone.utc).isoformat()
        state["last_error"] = None

    return results


# =========================================================
# MONITORAMENTO AUTOMÁTICO
# =========================================================

def monitoring_loop():
    while True:
        with state_lock:
            if not state["running"]:
                break

        try:
            scan_all()
        except Exception as exc:
            logger.exception("Erro na varredura")
            with state_lock:
                state["last_error"] = str(exc)[:250]

        time.sleep(max(POLL_SECONDS, 30))

    with state_lock:
        state["running"] = False


# =========================================================
# ROTAS PRINCIPAIS
# =========================================================

@app.get("/", response_class=HTMLResponse)
def home():
    return HTMLResponse(PAGE)


@app.get("/api/health")
def health():
    return {
        "status": "online",
        "application": APP_NAME,
        "version": APP_VERSION,
        "data_source": "Kraken",
        "quote_currency": QUOTE_CURRENCY,
        "pwa_enabled": True,
        "orders_enabled": ORDERS_ENABLED,
    }


@app.get("/api/status")
def get_status():
    with state_lock:
        return {
            "running": state["running"],
            "last_scan": state["last_scan"],
            "last_error": state["last_error"],
            "results": state["results"],
            "exchange": "Kraken",
            "mode": "spot_read_only",
            "orders_enabled": ORDERS_ENABLED,
            "timeframe": TIMEFRAME,
        }


@app.get("/api/markets")
def markets():
    try:
        return {
            "exchange": "Kraken",
            "quote": QUOTE_CURRENCY,
            "markets": get_supported_markets(),
        }
    except Exception as exc:
        logger.exception("Erro ao consultar mercados")
        raise HTTPException(status_code=502, detail="Não foi possível consultar os mercados da Kraken.")


@app.get("/api/scan")
def scan():
    try:
        return {"results": scan_all()}
    except Exception:
        logger.exception("Erro na varredura")
        raise HTTPException(status_code=502, detail="Falha ao consultar o mercado da Kraken.")


@app.post("/api/start")
def start_monitoring():
    global worker_thread

    with state_lock:
        if state["running"]:
            return {"status": "already_running"}

        state["running"] = True
        state["last_error"] = None

    worker_thread = threading.Thread(
        target=monitoring_loop,
        daemon=True
    )
    worker_thread.start()

    return {
        "status": "started",
        "message": "Monitoramento iniciado. Nenhuma ordem será enviada."
    }


@app.post("/api/stop")
def stop_monitoring():
    with state_lock:
        state["running"] = False

    return {"status": "stopping"}


# =========================================================
# CONSULTA DE SALDO PRIVADO
# =========================================================

@app.get("/api/account")
def account(x_app_token: str = Header(default="")):
    if not AUTOTRADER_ACCESS_TOKEN:
        raise HTTPException(
            status_code=503,
            detail="Configure AUTOTRADER_ACCESS_TOKEN no Render."
        )

    if x_app_token != AUTOTRADER_ACCESS_TOKEN:
        raise HTTPException(status_code=401, detail="Token do aplicativo inválido.")

    try:
        exchange = private_exchange()
        balance = exchange.fetch_balance()

        assets = ["BRL", "BTC", "ETH", "ADA", "SOL"]
        result = {}

        for asset in assets:
            item = balance.get(asset) or {}
            result[asset] = {
                "free": float(item.get("free") or 0),
                "used": float(item.get("used") or 0),
                "total": float(item.get("total") or 0),
            }

        return {
            "exchange": "Kraken",
            "account_type": "Spot",
            "balances": result,
            "orders_enabled": ORDERS_ENABLED,
        }

    except HTTPException:
        raise
    except Exception:
        logger.exception("Falha na consulta de saldo")
        raise HTTPException(
            status_code=502,
            detail="Não foi possível consultar o saldo. Confira as credenciais e permissões da API."
        )


# =========================================================
# PWA
# =========================================================

@app.get("/manifest.webmanifest")
def manifest():
    data = {
        "id": "/",
        "name": APP_NAME,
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
                "purpose": "any maskable"
            }
        ]
    }
    return JSONResponse(data, media_type="application/manifest+json")


@app.get("/icon.svg")
def icon():
    svg = """
    <svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 512 512">
      <rect width="512" height="512" rx="110" fill="#101827"/>
      <path d="M95 330 L190 230 L260 285 L405 120"
        fill="none" stroke="#35d39a" stroke-width="34"
        stroke-linecap="round" stroke-linejoin="round"/>
      <path d="M330 120 H405 V195"
        fill="none" stroke="#35d39a" stroke-width="34"
        stroke-linecap="round" stroke-linejoin="round"/>
      <circle cx="95" cy="330" r="18" fill="#ffffff"/>
    </svg>
    """
    return Response(content=svg, media_type="image/svg+xml")


@app.get("/sw.js")
def service_worker():
    js = """
    const CACHE_NAME = "autotrader-ia-v410";
    const FILES = ["/", "/manifest.webmanifest", "/icon.svg"];

    self.addEventListener("install", event => {
      event.waitUntil(
        caches.open(CACHE_NAME).then(cache => cache.addAll(FILES))
      );
      self.skipWaiting();
    });

    self.addEventListener("activate", event => {
      event.waitUntil(
        caches.keys().then(keys =>
          Promise.all(keys.filter(k => k !== CACHE_NAME).map(k => caches.delete(k)))
        )
      );
      self.clients.claim();
    });

    self.addEventListener("fetch", event => {
      if (event.request.method !== "GET") return;
      const url = new URL(event.request.url);
      if (url.pathname.startsWith("/api/")) return;

      event.respondWith(
        fetch(event.request).catch(() => caches.match(event.request))
      );
    });
    """
    return Response(
        content=js,
        media_type="application/javascript",
        headers={"Service-Worker-Allowed": "/"}
    )


# =========================================================
# INTERFACE DO APLICATIVO
# =========================================================

PAGE = r"""
<!DOCTYPE html>
<html lang="pt-BR">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<meta name="theme-color" content="#101827">
<link rel="manifest" href="/manifest.webmanifest">
<title>Binance AutoTrader IA</title>
<style>
*{box-sizing:border-box}
body{margin:0;background:#0b1220;color:#edf3ff;font-family:Arial,sans-serif}
header{padding:20px;background:#101827;border-bottom:1px solid #26344a}
h1{font-size:21px;margin:0 0 7px}
small{color:#9eacc2}
main{padding:15px;max-width:850px;margin:auto}
.card{background:#141f30;border:1px solid #26344a;border-radius:13px;padding:16px;margin-bottom:13px}
.status{display:flex;justify-content:space-between;align-items:center;gap:10px}
.dot{display:inline-block;width:9px;height:9px;border-radius:50%;background:#e7ad45;margin-right:7px}
button{border:0;border-radius:9px;padding:13px 16px;font-weight:bold;background:#35d39a;color:#071a16;margin:5px 4px 5px 0}
button.secondary{background:#34445c;color:white}
button:disabled{opacity:.5}
input{width:100%;padding:12px;border-radius:8px;border:1px solid #354761;background:#0b1220;color:white;margin:7px 0}
.result{border-top:1px solid #29384e;padding:12px 0}
.signal{font-weight:bold;color:#35d39a}
.wait{color:#e7ad45}
.error{color:#ff7777}
pre{white-space:pre-wrap;word-break:break-word;color:#b9c9df}
footer{color:#91a1b8;font-size:12px;padding:10px 0 25px}
</style>
</head>
<body>
<header>
<h1>Binance AutoTrader IA</h1>
<small>Kraken Spot • Mercado em BRL • Versão 4.1.0</small>
</header>
<main>
<div class="card status">
<div><span class="dot"></span><strong id="connection">Verificando conexão...</strong></div>
<div id="version">v4.1.0</div>
</div>

<div class="card">
<h3>Monitoramento do mercado</h3>
<p><small>Ativos: BTC, ETH, ADA e SOL. Período: 15 minutos.</small></p>
<button onclick="scan()">Analisar agora</button>
<button onclick="startBot()">Iniciar monitoramento</button>
<button class="secondary" onclick="stopBot()">Parar</button>
<p id="botstatus"><small>Monitoramento parado.</small></p>
</div>

<div class="card">
<h3>Resultados da análise</h3>
<div id="results"><small>Clique em Analisar agora para consultar o mercado.</small></div>
</div>

<div class="card">
<h3>Consultar saldo da Kraken</h3>
<small>Use um token do aplicativo configurado nas variáveis do Render.</small>
<input id="token" type="password" placeholder="Token do aplicativo">
<button onclick="getAccount()">Consultar saldo</button>
<div id="account"></div>
</div>

<div class="card">
<h3>Segurança</h3>
<p><small>Esta versão é somente leitura. Não envia ordens de compra ou venda e não utiliza alavancagem.</small></p>
<p><strong>Ordens reais:</strong> DESATIVADAS</p>
</div>

<footer>
Os sinais são indicadores técnicos, não garantem resultados. Verifique os mercados e as taxas antes de qualquer operação.
</footer>
</main>
<script>
if ("serviceWorker" in navigator) {
  window.addEventListener("load", () => navigator.serviceWorker.register("/sw.js"));
}

async function request(url, options={}) {
  const response = await fetch(url, options);
  const data = await response.json();
  if (!response.ok) throw new Error(data.detail || "Erro na solicitação.");
  return data;
}

async function health() {
  try {
    const data = await request("/api/health");
    document.getElementById("connection").textContent =
      data.status === "online" ? "Sistema online • Kraken" : "Sistema indisponível";
    document.getElementById("version").textContent = "v" + data.version;
  } catch(e) {
    document.getElementById("connection").textContent = "Falha na conexão";
  }
}

function showResults(items) {
  const area = document.getElementById("results");
  if (!items || !items.length) {
    area.innerHTML = "<small>Nenhum resultado disponível.</small>";
    return;
  }

  area.innerHTML = items.map(item => {
    let cls = "wait";
    if (item.signal === "BUY_WATCH") cls = "signal";
    if (item.signal === "ERROR" || item.signal === "UNAVAILABLE") cls = "error";

    return `<div class="result">
      <strong>${item.symbol}</strong>
      <span class="${cls}"> — ${item.signal}</span>
      <p>${item.reason || ""}</p>
      ${item.price !== undefined ? `<small>Preço: ${Number(item.price).toLocaleString("pt-BR")}</small>` : ""}
      ${item.indicators ? `<pre>EMA 9: ${item.indicators.EMA9}
EMA 21: ${item.indicators.EMA21}
EMA 200: ${item.indicators.EMA200}
RSI 14: ${item.indicators.RSI14}</pre>` : ""}
    </div>`;
  }).join("");
}

async function scan() {
  const area = document.getElementById("results");
  area.textContent = "Consultando a Kraken...";
  try {
    const data = await request("/api/scan");
    showResults(data.results);
  } catch(e) {
    area.textContent = e.message;
  }
}

async function startBot() {
  try {
    const data = await request("/api/start", {method:"POST"});
    document.getElementById("botstatus").textContent = data.message || data.status;
  } catch(e) {
    document.getElementById("botstatus").textContent = e.message;
  }
}

async function stopBot() {
  try {
    await request("/api/stop", {method:"POST"});
    document.getElementById("botstatus").textContent = "Solicitação para parar enviada.";
  } catch(e) {
    document.getElementById("botstatus").textContent = e.message;
  }
}

async function getAccount() {
  const token = document.getElementById("token").value;
  const area = document.getElementById("account");
  area.textContent = "Consultando saldo...";
  try {
    const data = await request("/api/account", {
      headers: {"X-App-Token": token}
    });
    area.innerHTML = "<pre>" + JSON.stringify(data.balances, null, 2) + "</pre>";
  } catch(e) {
    area.textContent = e.message;
  }
}

health();
</script>
</body>
</html>
"""


@app.on_event("shutdown")
def shutdown_event():
    with state_lock:
        state["running"] = False
