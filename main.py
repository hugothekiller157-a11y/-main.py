"""
AutoTrader IA 5.3.0 — motor adaptativo (módulo independente)
Integração segura: este módulo NÃO envia ordens e NÃO altera carteiras.
Entrada de candles: lista de dicts com open, high, low, close, volume.
"""

from __future__ import annotations

from dataclasses import dataclass, asdict
from statistics import mean, pstdev
from typing import Any, Dict, List, Optional, Sequence, Tuple
import math


ENGINE_VERSION = "5.3.0"
MIN_CANDLES = 60


@dataclass
class EngineConfig:
    fee_rate: float = 0.0026
    slippage_rate: float = 0.0005
    min_backtest_trades: int = 8
    max_drawdown_limit: float = 0.12
    min_expectancy: float = 0.0
    stop_loss_pct: float = 0.02
    take_profit_pct: float = 0.04
    max_parameter_step: float = 0.10


def _ema(values: Sequence[float], period: int) -> List[float]:
    if not values:
        return []
    alpha = 2.0 / (period + 1.0)
    out = [float(values[0])]
    for value in values[1:]:
        out.append(alpha * float(value) + (1.0 - alpha) * out[-1])
    return out


def _rsi(values: Sequence[float], period: int = 14) -> List[float]:
    if len(values) < 2:
        return [50.0] * len(values)
    gains, losses = [], []
    for i in range(1, len(values)):
        delta = values[i] - values[i - 1]
        gains.append(max(delta, 0.0))
        losses.append(max(-delta, 0.0))
    result = [50.0] * min(period, len(values))
    avg_gain = mean(gains[:period]) if gains else 0.0
    avg_loss = mean(losses[:period]) if losses else 0.0
    for i in range(period, len(values)):
        if i > period:
            avg_gain = ((period - 1) * avg_gain + gains[i - 1]) / period
            avg_loss = ((period - 1) * avg_loss + losses[i - 1]) / period
        if avg_loss <= 1e-12:
            result.append(100.0 if avg_gain > 0 else 50.0)
        else:
            rs = avg_gain / avg_loss
            result.append(100.0 - 100.0 / (1.0 + rs))
    return (result + [50.0] * len(values))[:len(values)]


def _atr_pct(candles: Sequence[dict], period: int = 14) -> float:
    if len(candles) < 2:
        return 0.0
    trs = []
    for i in range(1, len(candles)):
        c, prev = candles[i], candles[i - 1]
        tr = max(
            float(c["high"]) - float(c["low"]),
            abs(float(c["high"]) - float(prev["close"])),
            abs(float(c["low"]) - float(prev["close"])),
        )
        trs.append(tr)
    sample = trs[-period:]
    last = float(candles[-1]["close"])
    return (mean(sample) / last) if sample and last > 0 else 0.0


def detect_regime(candles: Sequence[dict]) -> Dict[str, Any]:
    """Classifica tendência, lateralidade ou volatilidade elevada."""
    if len(candles) < MIN_CANDLES:
        return {"regime": "dados_insuficientes", "confidence": 0.0,
                "atr_pct": None, "trend_strength": None}
    closes = [float(c["close"]) for c in candles]
    e20, e50 = _ema(closes, 20), _ema(closes, 50)
    atr = _atr_pct(candles)
    base = closes[-20:]
    volatility = pstdev(base) / mean(base) if mean(base) else 0.0
    slope = (e20[-1] - e20[-10]) / e20[-10] if e20[-10] else 0.0
    alignment = 1.0 if e20[-1] > e50[-1] else -1.0
    strength = abs(slope) * 100.0

    if atr >= 0.025 or volatility >= 0.035:
        regime = "alta_volatilidade"
        confidence = min(0.95, 0.55 + atr * 8 + volatility * 3)
    elif abs(slope) >= 0.003 and alignment * slope > 0:
        regime = "tendencia_alta" if slope > 0 else "tendencia_baixa"
        confidence = min(0.95, 0.50 + strength * 8)
    else:
        regime = "lateral"
        confidence = max(0.50, 1.0 - strength * 8)
    return {
        "regime": regime,
        "confidence": round(confidence, 4),
        "atr_pct": round(atr, 6),
        "trend_strength": round(strength, 4),
        "ema20": round(e20[-1], 8),
        "ema50": round(e50[-1], 8),
    }


def generate_strategy_signals(candles: Sequence[dict]) -> Dict[str, List[int]]:
    """
    Sinais por candle: 1 compra, -1 venda, 0 neutro.
    Indicadores usam apenas dados até o candle avaliado.
    """
    closes = [float(c["close"]) for c in candles]
    if len(closes) < MIN_CANDLES:
        return {"trend": [], "mean_reversion": [], "breakout": []}
    e9, e21, e50 = _ema(closes, 9), _ema(closes, 21), _ema(closes, 50)
    rsi = _rsi(closes, 14)
    trend, revert, breakout = [], [], []
    for i in range(len(closes)):
        if i < 50:
            trend.append(0); revert.append(0); breakout.append(0)
            continue
        trend.append(1 if e9[i] > e21[i] and closes[i] > e50[i]
                     else (-1 if e9[i] < e21[i] and closes[i] < e50[i] else 0))
        revert.append(1 if rsi[i] <= 28 else (-1 if rsi[i] >= 72 else 0))
        lookback = closes[max(0, i - 20):i]
        high = max(lookback) if lookback else closes[i]
        low = min(lookback) if lookback else closes[i]
        breakout.append(1 if closes[i] > high else (-1 if closes[i] < low else 0))
    return {"trend": trend, "mean_reversion": revert, "breakout": breakout}


def backtest_strategy(
    candles: Sequence[dict],
    signals: Sequence[int],
    config: Optional[EngineConfig] = None,
    start_index: int = 50,
) -> Dict[str, Any]:
    """
    Simulação long-only, uma posição por vez, execução no close seguinte.
    Taxa e slippage são cobrados na entrada e saída. Sem alavancagem.
    """
    cfg = config or EngineConfig()
    if len(candles) != len(signals) or len(candles) < start_index + 3:
        return {"valid": False, "reason": "dados_insuficientes"}
    cash, qty, entry = 1.0, 0.0, 0.0
    invested = 0.0
    equity_curve = []
    trade_returns = []
    entry_cost = cfg.fee_rate + cfg.slippage_rate
    for i in range(start_index, len(candles) - 1):
        price = float(candles[i + 1]["open"])
        if price <= 0:
            continue
        if qty > 0:
            pnl_pct = (price - entry) / entry
            exit_signal = signals[i] < 0 or pnl_pct <= -cfg.stop_loss_pct or pnl_pct >= cfg.take_profit_pct
            if exit_signal:
                proceeds = qty * price * (1.0 - entry_cost)
                trade_returns.append((proceeds / invested) - 1.0 if invested > 0 else pnl_pct - 2 * entry_cost)
                cash += proceeds
                qty, entry, invested = 0.0, 0.0, 0.0
        elif signals[i] > 0 and cash > 0:
            spend = cash
            qty = spend * (1.0 - entry_cost) / price
            entry = price * (1.0 + cfg.slippage_rate)
            invested = spend
            cash = 0.0
        mark = cash + qty * float(candles[i + 1]["close"])
        equity_curve.append(mark)
    if qty > 0:
        final_price = float(candles[-1]["close"])
        cash += qty * final_price * (1.0 - entry_cost)
        trade_returns.append((cash / invested) - 1.0 if invested > 0 else 0.0)
        qty = 0.0
    final_equity = cash
    peak, max_dd = 1.0, 0.0
    for value in equity_curve + [final_equity]:
        peak = max(peak, value)
        if peak > 0:
            max_dd = max(max_dd, (peak - value) / peak)
    wins = [x for x in trade_returns if x > 0]
    losses = [x for x in trade_returns if x <= 0]
    gross_profit = sum(wins)
    gross_loss = abs(sum(losses))
    return {
        "valid": True,
        "trades": len(trade_returns),
        "return_pct": round((final_equity - 1.0) * 100, 4),
        "max_drawdown_pct": round(max_dd * 100, 4),
        "win_rate_pct": round(100 * len(wins) / len(trade_returns), 2) if trade_returns else 0.0,
        "profit_factor": round(gross_profit / gross_loss, 4) if gross_loss > 0 else None,
        "expectancy_pct": round(100 * mean(trade_returns), 4) if trade_returns else None,
    }


def evaluate_strategies(
    candles: Sequence[dict],
    config: Optional[EngineConfig] = None,
) -> Dict[str, Any]:
    """
    Walk-forward simples: usa bloco inicial para aquecimento e avalia somente
    o bloco final. Não escolhe estratégia se amostra/risco não passarem.
    """
    cfg = config or EngineConfig()
    if len(candles) < 180:
        return {"engine_version": ENGINE_VERSION, "eligible": False,
                "reason": "necessario_minimo_180_candles"}
    split = int(len(candles) * 0.65)
    test = candles[split:]
    all_signals = generate_strategy_signals(candles)
    reports = {}
    for name, signals in all_signals.items():
        test_signals = signals[split:]
        reports[name] = backtest_strategy(test, test_signals, cfg, start_index=0)
    eligible = []
    for name, report in reports.items():
        if (report.get("valid") and report.get("trades", 0) >= cfg.min_backtest_trades
                and report.get("max_drawdown_pct", 100) / 100 <= cfg.max_drawdown_limit
                and (report.get("expectancy_pct") or -1) > cfg.min_expectancy * 100):
            eligible.append((name, report))
    eligible.sort(key=lambda item: (
        item[1].get("expectancy_pct", -999),
        -(item[1].get("max_drawdown_pct", 999))
    ), reverse=True)
    selected = eligible[0][0] if eligible else "sem_estrategia_validada"
    return {
        "engine_version": ENGINE_VERSION,
        "eligible": bool(eligible),
        "selected_strategy": selected,
        "regime": detect_regime(candles),
        "reports": reports,
        "validation": {
            "test_fraction": 0.35,
            "minimum_trades": cfg.min_backtest_trades,
            "maximum_drawdown_pct": cfg.max_drawdown_limit * 100,
            "fees_included": True,
            "slippage_included": True,
        },
        "warning": "Backtest historico nao garante resultado futuro. Use somente em simulacao.",
    }


def adaptive_decision(candles: Sequence[dict], config: Optional[EngineConfig] = None) -> Dict[str, Any]:
    """Decisão conservadora: sem validação suficiente, não autoriza entrada."""
    report = evaluate_strategies(candles, config)
    if not report.get("eligible"):
        return {
            "engine_version": ENGINE_VERSION,
            "action": "NEUTRO",
            "reason": report.get("reason", "nenhuma_estrategia_aprovada"),
            "report": report,
        }
    strategy = report["selected_strategy"]
    signals = generate_strategy_signals(candles).get(strategy, [])
    signal = signals[-1] if signals else 0
    action = "COMPRA" if signal > 0 else ("VENDA" if signal < 0 else "NEUTRO")
    return {
        "engine_version": ENGINE_VERSION,
        "action": action,
        "strategy": strategy,
        "regime": report["regime"]["regime"],
        "report": report,
    }
