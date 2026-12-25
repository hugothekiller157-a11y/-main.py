
"""
AutoTrader IA 5.6.0 — Motor Adaptativo
Módulo independente de análise e simulação.

- Não envia ordens.
- Não acessa carteiras.
- Não altera saldos.
- Não habilita operações reais.
- Backtest long-only, sem alavancagem.
- Sinais calculados sem utilizar candles futuros.
- Stops e alvos avaliados com OHLC.
- Validação walk-forward em três períodos.
"""

from __future__ import annotations

from dataclasses import dataclass
from statistics import mean, pstdev
from typing import Any, Dict, List, Optional, Sequence
import math


ENGINE_VERSION = "5.6.0"
MIN_CANDLES = 180
MIN_TEST_CANDLES = 60


@dataclass
class EngineConfig:
    fee_rate: float = 0.0026
    slippage_rate: float = 0.0005

    min_backtest_trades: int = 8
    max_drawdown_limit: float = 0.12
    min_expectancy: float = 0.0

    stop_loss_pct: float = 0.02
    take_profit_pct: float = 0.04

    test_fraction: float = 0.60
    min_test_candles: int = MIN_TEST_CANDLES

    walk_forward_folds: int = 3
    min_fold_candles: int = 30

    max_parameter_step: float = 0.10


# ============================================================
# VALIDAÇÃO
# ============================================================

def _validate_config(cfg: EngineConfig) -> None:
    if not 0 <= cfg.fee_rate < 1:
        raise ValueError("fee_rate inválida.")

    if not 0 <= cfg.slippage_rate < 1:
        raise ValueError("slippage_rate inválida.")

    if cfg.min_backtest_trades < 1:
        raise ValueError("min_backtest_trades deve ser positivo.")

    if not 0 < cfg.max_drawdown_limit < 1:
        raise ValueError("max_drawdown_limit inválido.")

    if not 0 < cfg.stop_loss_pct < 1:
        raise ValueError("stop_loss_pct inválido.")

    if not 0 < cfg.take_profit_pct < 1:
        raise ValueError("take_profit_pct inválido.")

    if not 0 < cfg.test_fraction < 0.8:
        raise ValueError("test_fraction inválido.")

    if cfg.walk_forward_folds < 2:
        raise ValueError("São necessárias pelo menos 2 janelas.")

    if cfg.min_fold_candles < 10:
        raise ValueError("min_fold_candles inválido.")

    if cfg.min_test_candles < 1:
        raise ValueError("min_test_candles inválido.")


def _normalize_candles(
    candles: Sequence[dict],
) -> List[Dict[str, float]]:

    if not candles:
        return []

    normalized = []

    for index, candle in enumerate(candles):
        try:
            opening = float(candle["open"])
            high = float(candle["high"])
            low = float(candle["low"])
            close = float(candle["close"])
            volume = float(candle.get("volume", 0.0))

        except (KeyError, TypeError, ValueError):
            raise ValueError(
                f"Candle inválido na posição {index}."
            )

        values = [opening, high, low, close, volume]

        if not all(math.isfinite(v) for v in values):
            raise ValueError(
                f"Valor não finito no candle {index}."
            )

        if min(opening, high, low, close) <= 0:
            raise ValueError(
                f"Preço inválido no candle {index}."
            )

        if volume < 0:
            raise ValueError(
                f"Volume negativo no candle {index}."
            )

        if high < max(opening, close, low):
            raise ValueError(
                f"Máxima inconsistente no candle {index}."
            )

        if low > min(opening, close, high):
            raise ValueError(
                f"Mínima inconsistente no candle {index}."
            )

        normalized.append({
            "open": opening,
            "high": high,
            "low": low,
            "close": close,
            "volume": volume,
        })

    return normalized


# ============================================================
# INDICADORES
# ============================================================

def _ema(
    values: Sequence[float],
    period: int,
) -> List[float]:

    if period <= 0:
        raise ValueError("Período EMA inválido.")

    if not values:
        return []

    alpha = 2.0 / (period + 1.0)
    output = [float(values[0])]

    for value in values[1:]:
        output.append(
            alpha * float(value)
            + (1.0 - alpha) * output[-1]
        )

    return output


def _rsi(
    values: Sequence[float],
    period: int = 14,
) -> List[float]:

    if period <= 0:
        raise ValueError("Período RSI inválido.")

    size = len(values)

    if size == 0:
        return []

    if size <= period:
        return [50.0] * size

    gains = []
    losses = []

    for i in range(1, size):
        delta = float(values[i]) - float(values[i - 1])
        gains.append(max(delta, 0.0))
        losses.append(max(-delta, 0.0))

    avg_gain = mean(gains[:period])
    avg_loss = mean(losses[:period])

    result = [50.0] * period

    for i in range(period, size):
        if i > period:
            avg_gain = (
                (period - 1) * avg_gain + gains[i - 1]
            ) / period

            avg_loss = (
                (period - 1) * avg_loss + losses[i - 1]
            ) / period

        if avg_loss <= 1e-12:
            value = 100.0 if avg_gain > 0 else 50.0
        else:
            rs = avg_gain / avg_loss
            value = 100.0 - (100.0 / (1.0 + rs))

        result.append(value)

    return result[:size]


def _atr_pct(
    candles: Sequence[dict],
    period: int = 14,
) -> float:

    if len(candles) < 2:
        return 0.0

    true_ranges = []

    for i in range(1, len(candles)):
        current = candles[i]
        previous = candles[i - 1]

        tr = max(
            current["high"] - current["low"],
            abs(current["high"] - previous["close"]),
            abs(current["low"] - previous["close"]),
        )

        true_ranges.append(tr)

    sample = true_ranges[-period:]
    last_close = candles[-1]["close"]

    if not sample or last_close <= 0:
        return 0.0

    return mean(sample) / last_close


# ============================================================
# REGIME DE MERCADO
# ============================================================

def detect_regime(
    candles: Sequence[dict],
) -> Dict[str, Any]:

    try:
        data = _normalize_candles(candles)
    except ValueError as exc:
        return {
            "regime": "dados_invalidos",
            "confidence": 0.0,
            "reason": str(exc),
        }

    if len(data) < MIN_CANDLES:
        return {
            "regime": "dados_insuficientes",
            "confidence": 0.0,
            "atr_pct": None,
            "trend_strength": None,
            "candles": len(data),
            "required": MIN_CANDLES,
        }

    closes = [c["close"] for c in data]

    ema20 = _ema(closes, 20)
    ema50 = _ema(closes, 50)

    atr = _atr_pct(data)

    recent = closes[-20:]
    average_price = mean(recent)

    volatility = (
        pstdev(recent) / average_price
        if average_price > 0 else 0.0
    )

    reference = ema20[-10]

    slope = (
        (ema20[-1] - reference) / reference
        if reference > 0 else 0.0
    )

    alignment = (
        1.0 if ema20[-1] > ema50[-1]
        else -1.0 if ema20[-1] < ema50[-1]
        else 0.0
    )

    strength = abs(slope) * 100.0

    if atr >= 0.025 or volatility >= 0.035:
        regime = "alta_volatilidade"
        confidence = min(
            0.95,
            0.55 + atr * 8 + volatility * 3,
        )

    elif abs(slope) >= 0.003 and alignment * slope > 0:
        regime = (
            "tendencia_alta"
            if slope > 0 else "tendencia_baixa"
        )

        confidence = min(
            0.95,
            0.50 + strength * 8,
        )

    else:
        regime = "lateral"
        confidence = max(
            0.50,
            1.0 - strength * 8,
        )

    return {
        "regime": regime,
        "confidence": round(confidence, 4),
        "atr_pct": round(atr, 6),
        "volatility_pct": round(volatility * 100, 4),
        "trend_strength": round(strength, 4),
        "slope": round(slope, 6),
        "ema20": round(ema20[-1], 8),
        "ema50": round(ema50[-1], 8),
        "candles": len(data),
    }


# ============================================================
# SINAIS
# ============================================================

def generate_strategy_signals(
    candles: Sequence[dict],
) -> Dict[str, List[int]]:
    """
    1 = compra
    -1 = saída
    0 = neutro

    Os sinais usam somente dados disponíveis
    até o fechamento de cada candle.
    """

    data = _normalize_candles(candles)
    closes = [c["close"] for c in data]

    if len(closes) < MIN_CANDLES:
        return {
            "trend": [],
            "mean_reversion": [],
            "breakout": [],
        }

    ema9 = _ema(closes, 9)
    ema21 = _ema(closes, 21)
    ema50 = _ema(closes, 50)
    rsi = _rsi(closes, 14)

    trend = [0] * len(closes)
    revert = [0] * len(closes)
    breakout = [0] * len(closes)

    for i in range(50, len(closes)):

        if ema9[i] > ema21[i] and closes[i] > ema50[i]:
            trend[i] = 1

        elif ema9[i] < ema21[i] and closes[i] < ema50[i]:
            trend[i] = -1

        if rsi[i] <= 28:
            revert[i] = 1

        elif rsi[i] >= 72:
            revert[i] = -1

        previous = closes[max(0, i - 20):i]

        if previous:
            previous_high = max(previous)
            previous_low = min(previous)

            if closes[i] > previous_high:
                breakout[i] = 1

            elif closes[i] < previous_low:
                breakout[i] = -1

    return {
        "trend": trend,
        "mean_reversion": revert,
        "breakout": breakout,
    }


# ============================================================
# EXECUÇÃO SIMULADA DE STOP E ALVO
# ============================================================

def _intrabar_exit(
    candle: Dict[str, float],
    entry_price: float,
    config: EngineConfig,
) -> Optional[float]:
    """
    Retorna preço de saída antes de taxas e slippage.

    Se stop e alvo forem atingidos no mesmo candle,
    assume o stop primeiro, de forma conservadora.

    Gaps:
    - Stop: usa a abertura se ela estiver abaixo do stop.
    - Alvo: usa a abertura se ela estiver acima do alvo.
    """

    stop_price = (
        entry_price * (1.0 - config.stop_loss_pct)
    )

    target_price = (
        entry_price * (1.0 + config.take_profit_pct)
    )

    stop_hit = candle["low"] <= stop_price
    target_hit = candle["high"] >= target_price

    if stop_hit:
        if candle["open"] <= stop_price:
            return candle["open"]
        return stop_price

    if target_hit:
        if candle["open"] >= target_price:
            return candle["open"]
        return target_price

    return None


# ============================================================
# BACKTEST
# ============================================================

def backtest_strategy(
    candles: Sequence[dict],
    signals: Sequence[int],
    config: Optional[EngineConfig] = None,
    start_index: int = 50,
) -> Dict[str, Any]:
    """
    Backtest long-only.

    - Entrada no próximo open.
    - Saída por sinal no próximo open.
    - Stop e alvo avaliados por OHLC.
    - Se stop e alvo ocorrerem no mesmo candle,
      o stop tem prioridade.
    - Taxas e slippage nas duas pontas.
    - Uma posição por vez.
    - Sem alavancagem.
    - Patrimônio marcado a mercado sem
      descontar taxas repetidamente.
    """

    cfg = config or EngineConfig()
    _validate_config(cfg)

    try:
        data = _normalize_candles(candles)
    except ValueError as exc:
        return {
            "valid": False,
            "reason": "dados_invalidos",
            "detail": str(exc),
        }

    if len(data) != len(signals):
        return {
            "valid": False,
            "reason": "candles_signals_diferentes",
        }

    if any(
        signal not in (-1, 0, 1)
        for signal in signals
    ):
        return {
            "valid": False,
            "reason": "sinal_invalido",
        }

    if len(data) < start_index + 3:
        return {
            "valid": False,
            "reason": "dados_insuficientes",
        }

    cash = 1.0
    quantity = 0.0
    entry_price = 0.0
    entry_equity = 0.0

    equity_curve = [1.0]
    trade_returns = []

    fee = cfg.fee_rate
    slippage = cfg.slippage_rate

    def close_position(raw_price: float) -> None:
        nonlocal cash, quantity, entry_price, entry_equity

        sell_price = raw_price * (1.0 - slippage)

        proceeds = (
            quantity
            * sell_price
            * (1.0 - fee)
        )

        trade_return = (
            proceeds / entry_equity - 1.0
            if entry_equity > 0 else 0.0
        )

        cash = proceeds
        trade_returns.append(trade_return)

        quantity = 0.0
        entry_price = 0.0
        entry_equity = 0.0

    for i in range(start_index, len(data) - 1):

        candle = data[i + 1]
        execution_open = candle["open"]

        # A posição que já estava aberta pode sair
        # por stop, alvo ou sinal de saída.
        if quantity > 0:

            intrabar_price = _intrabar_exit(
                candle,
                entry_price,
                cfg,
            )

            if intrabar_price is not None:
                close_position(intrabar_price)

            elif signals[i] < 0:
                close_position(execution_open)

        # Entrada no próximo open após sinal de compra.
        if quantity == 0 and signals[i] > 0 and cash > 0:

            entry_equity = cash

            buy_price = execution_open * (1.0 + slippage)

            quantity = (
                cash * (1.0 - fee) / buy_price
            )

            entry_price = buy_price
            cash = 0.0

            # A entrada também pode sofrer stop ou alvo
            # dentro do candle em que foi executada.
            intrabar_price = _intrabar_exit(
                candle,
                entry_price,
                cfg,
            )

            if intrabar_price is not None:
                close_position(intrabar_price)

        # Patrimônio estimado de liquidação.
        # Custos de saída são estimados uma vez no valor
        # marcado, não debitados do saldo a cada candle.
        if quantity > 0:
            marked_equity = (
                quantity
                * candle["close"]
                * (1.0 - slippage)
                * (1.0 - fee)
            )
        else:
            marked_equity = cash

        equity_curve.append(marked_equity)

    # Encerramento obrigatório no último fechamento.
    if quantity > 0:
        close_position(data[-1]["close"])
        equity_curve.append(cash)

    final_equity = cash

    peak = 1.0
    max_drawdown = 0.0

    for value in equity_curve:
        peak = max(peak, value)

        if peak > 0:
            drawdown = (peak - value) / peak
            max_drawdown = max(max_drawdown, drawdown)

    wins = [x for x in trade_returns if x > 0]
    losses = [x for x in trade_returns if x <= 0]

    gross_profit = sum(wins)
    gross_loss = abs(sum(losses))

    profit_factor = (
        gross_profit / gross_loss
        if gross_loss > 0 else None
    )

    expectancy = (
        mean(trade_returns)
        if trade_returns else None
    )

    return {
        "valid": True,
        "trades": len(trade_returns),
        "return_pct": round(
            (final_equity - 1.0) * 100, 4
        ),
        "max_drawdown_pct": round(
            max_drawdown * 100, 4
        ),
        "win_rate_pct": round(
            100 * len(wins) / len(trade_returns), 2
        ) if trade_returns else 0.0,
        "profit_factor": round(
            profit_factor, 4
        ) if profit_factor is not None else None,
        "expectancy_pct": round(
            expectancy * 100, 4
        ) if expectancy is not None else None,
        "initial_equity": 1.0,
        "final_equity": round(final_equity, 8),
        "fees_included": True,
        "slippage_included": True,
        "leverage": False,
        "trade_returns_pct": [
            round(value * 100, 6)
            for value in trade_returns
        ],
    }


# ============================================================
# WALK-FORWARD
# ============================================================

def _walk_forward_evaluation(
    candles: Sequence[dict],
    signals: Sequence[int],
    config: EngineConfig,
) -> Dict[str, Any]:

    total = len(candles)

    test_start = int(
        total * (1.0 - config.test_fraction)
    )

    test_length = total - test_start

    if test_length < config.min_test_candles:
        return {
            "valid": False,
            "reason": "periodo_de_teste_insuficiente",
            "test_candles": test_length,
            "required": config.min_test_candles,
        }

    fold_count = min(
        config.walk_forward_folds,
        test_length // config.min_fold_candles,
    )

    if fold_count < 2:
        return {
            "valid": False,
            "reason": "janelas_walk_forward_insuficientes",
        }

    boundaries = []

    for fold in range(fold_count):
        begin = test_start + (
            fold * test_length // fold_count
        )

        end = test_start + (
            (fold + 1) * test_length // fold_count
        )

        if end - begin < config.min_fold_candles:
            continue

        boundaries.append((begin, end))

    if len(boundaries) < 2:
        return {
            "valid": False,
            "reason": "janelas_walk_forward_insuficientes",
        }

    fold_reports = []
    all_returns = []

    for fold_number, (begin, end) in enumerate(
        boundaries,
        start=1,
    ):

        fold_report = backtest_strategy(
            candles[begin:end],
            signals[begin:end],
            config,
            start_index=0,
        )

        if not fold_report.get("valid"):
            continue

        returns = [
            value / 100.0
            for value in fold_report.get(
                "trade_returns_pct", []
            )
        ]

        all_returns.extend(returns)

        fold_reports.append({
            "fold": fold_number,
            "start_index": begin,
            "end_index": end,
            "candles": end - begin,
            "trades": fold_report["trades"],
            "return_pct": fold_report["return_pct"],
            "max_drawdown_pct": (
                fold_report["max_drawdown_pct"]
            ),
            "win_rate_pct": fold_report["win_rate_pct"],
            "expectancy_pct": (
                fold_report["expectancy_pct"]
            ),
        })

    if len(fold_reports) < 2:
        return {
            "valid": False,
            "reason": "backtest_walk_forward_insuficiente",
            "folds": fold_reports,
        }

    wins = [value for value in all_returns if value > 0]
    losses = [value for value in all_returns if value <= 0]

    gross_profit = sum(wins)
    gross_loss = abs(sum(losses))

    profit_factor = (
        gross_profit / gross_loss
        if gross_loss > 0 else None
    )

    expectancy = (
        mean(all_returns)
        if all_returns else None
    )

    # Cada janela é reiniciada com capital 1.0.
    # O retorno combinado encadeia os resultados das janelas.
    combined_equity = 1.0

    for fold in fold_reports:
        combined_equity *= (
            1.0 + fold["return_pct"] / 100.0
        )

    total_trades = len(all_returns)

    return {
        "valid": True,
        "method": "walk_forward",
        "folds": fold_reports,
        "fold_count": len(fold_reports),
        "trades": total_trades,
        "return_pct": round(
            (combined_equity - 1.0) * 100, 4
        ),
        "max_drawdown_pct": round(
            max(
                fold["max_drawdown_pct"]
                for fold in fold_reports
            ),
            4,
        ),
        "win_rate_pct": round(
            100 * len(wins) / total_trades, 2
        ) if total_trades else 0.0,
        "profit_factor": round(
            profit_factor, 4
        ) if profit_factor is not None else None,
        "expectancy_pct": round(
            expectancy * 100, 4
        ) if expectancy is not None else None,
        "initial_equity": 1.0,
        "final_equity": round(combined_equity, 8),
        "fees_included": True,
        "slippage_included": True,
        "leverage": False,
    }


# ============================================================
# AVALIAÇÃO DAS ESTRATÉGIAS
# ============================================================

def evaluate_strategies(
    candles: Sequence[dict],
    config: Optional[EngineConfig] = None,
) -> Dict[str, Any]:

    cfg = config or EngineConfig()
    _validate_config(cfg)

    try:
        data = _normalize_candles(candles)

    except ValueError as exc:
        return {
            "engine_version": ENGINE_VERSION,
            "eligible": False,
            "reason": "dados_invalidos",
            "detail": str(exc),
        }

    if len(data) < MIN_CANDLES:
        return {
            "engine_version": ENGINE_VERSION,
            "eligible": False,
            "reason": "necessario_minimo_180_candles",
            "candles": len(data),
            "required": MIN_CANDLES,
        }

    try:
        all_signals = generate_strategy_signals(data)

    except ValueError as exc:
        return {
            "engine_version": ENGINE_VERSION,
            "eligible": False,
            "reason": "falha_na_geracao_de_sinais",
            "detail": str(exc),
        }

    reports = {}

    for name, signals in all_signals.items():
        reports[name] = _walk_forward_evaluation(
            data,
            signals,
            cfg,
        )

    eligible = []

    for name, report in reports.items():

        if not report.get("valid"):
            continue

        trades = report.get("trades", 0)

        drawdown = (
            report.get("max_drawdown_pct", 100) / 100
        )

        expectancy = report.get("expectancy_pct")

        if expectancy is None:
            continue

        expectancy_fraction = expectancy / 100.0

        enough_trades = (
            trades >= cfg.min_backtest_trades
        )

        acceptable_drawdown = (
            drawdown <= cfg.max_drawdown_limit
        )

        positive_expectancy = (
            expectancy_fraction > cfg.min_expectancy
        )

        # Exige também resultado positivo em pelo
        # menos duas janelas walk-forward.
        positive_folds = sum(
            1
            for fold in report.get("folds", [])
            if fold["return_pct"] > 0
        )

        consistent_folds = positive_folds >= 2

        if (
            enough_trades
            and acceptable_drawdown
            and positive_expectancy
            and consistent_folds
        ):
            eligible.append((name, report))

    eligible.sort(
        key=lambda item: (
            item[1]["expectancy_pct"],
            -item[1]["max_drawdown_pct"],
            item[1]["trades"],
        ),
        reverse=True,
    )

    selected = (
        eligible[0][0]
        if eligible
        else "sem_estrategia_validada"
    )

    return {
        "engine_version": ENGINE_VERSION,
        "eligible": bool(eligible),
        "selected_strategy": selected,
        "regime": detect_regime(data),
        "reports": reports,
        "validation": {
            "method": "walk_forward",
            "test_fraction": cfg.test_fraction,
            "walk_forward_folds": cfg.walk_forward_folds,
            "minimum_fold_candles": cfg.min_fold_candles,
            "minimum_test_candles": cfg.min_test_candles,
            "minimum_trades": cfg.min_backtest_trades,
            "maximum_drawdown_pct": (
                cfg.max_drawdown_limit * 100
            ),
            "minimum_expectancy_pct": (
                cfg.min_expectancy * 100
            ),
            "requires_two_positive_folds": True,
            "fees_included": True,
            "slippage_included": True,
            "leverage": False,
        },
        "warning": (
            "Backtest historico nao garante resultado futuro. "
            "Walk-forward nao elimina riscos de sobreajuste. "
            "Use somente em simulacao."
        ),
    }


# ============================================================
# DECISÃO ADAPTATIVA
# ============================================================

def adaptive_decision(
    candles: Sequence[dict],
    config: Optional[EngineConfig] = None,
) -> Dict[str, Any]:
    """
    Só considera uma estratégia se ela passar
    pelos critérios de validação.

    Esta função apenas analisa sinais.
    Não executa operações.
    """

    report = evaluate_strategies(candles, config)

    if not report.get("eligible"):
        return {
            "engine_version": ENGINE_VERSION,
            "action": "NEUTRO",
            "reason": report.get(
                "reason",
                "nenhuma_estrategia_aprovada",
            ),
            "report": report,
        }

    strategy = report["selected_strategy"]

    try:
        signals = generate_strategy_signals(candles)

    except ValueError as exc:
        return {
            "engine_version": ENGINE_VERSION,
            "action": "NEUTRO",
            "reason": "dados_invalidos",
            "detail": str(exc),
            "report": report,
        }

    selected_signals = signals.get(strategy, [])

    signal = (
        selected_signals[-1]
        if selected_signals else 0
    )

    if signal > 0:
        action = "COMPRA"

    elif signal < 0:
        action = "VENDA"

    else:
        action = "NEUTRO"

    return {
        "engine_version": ENGINE_VERSION,
        "action": action,
        "strategy": strategy,
        "regime": report["regime"]["regime"],
        "reason": (
            "estrategia_validada"
            if signal != 0
            else "sem_sinal_de_entrada_ou_saida"
        ),
        "report": report,
    }
