"""
AutoTrader IA 5.8.1 — Motor Adaptativo com auditoria.

- Não envia ordens.
- Não acessa carteiras.
- Não altera saldos.
- Não habilita operações reais.
- Backtest long-only, sem alavancagem.
- Sinais sem utilização de candles futuros.
- Stops e alvos avaliados com OHLC.
- Validação walk-forward com curva de patrimônio composta.
- Auditoria individual de entradas, saídas, taxas e retornos.
"""

from dataclasses import dataclass
import math
import statistics


ENGINE_VERSION = "5.8.1"

MIN_CANDLES = 180
MIN_TEST_CANDLES = 60
INDICATOR_WARMUP = 50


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
    walk_forward_folds: int = 3
    min_fold_candles: int = 30

    # Mantido por compatibilidade.
    # Não existe otimização de parâmetros nesta versão.
    max_parameter_step: float = 0.10


def _validate_config(config=None):
    if config is None:
        config = EngineConfig()

    if not isinstance(config, EngineConfig):
        raise TypeError(
            "config deve ser uma instância de EngineConfig"
        )

    numeric_values = (
        config.fee_rate,
        config.slippage_rate,
        config.max_drawdown_limit,
        config.min_expectancy,
        config.stop_loss_pct,
        config.take_profit_pct,
        config.test_fraction,
        config.max_parameter_step
    )

    if not all(math.isfinite(float(v)) for v in numeric_values):
        raise ValueError("Configuração contém valor não finito")

    if not 0 <= config.fee_rate < 1:
        raise ValueError("fee_rate inválido")

    if not 0 <= config.slippage_rate < 1:
        raise ValueError("slippage_rate inválido")

    if config.min_backtest_trades < 1:
        raise ValueError("min_backtest_trades deve ser positivo")

    if not 0 < config.max_drawdown_limit < 1:
        raise ValueError("max_drawdown_limit inválido")

    if config.min_expectancy < 0:
        raise ValueError("min_expectancy não pode ser negativo")

    if not 0 < config.stop_loss_pct < 1:
        raise ValueError("stop_loss_pct inválido")

    if not 0 < config.take_profit_pct < 1:
        raise ValueError("take_profit_pct inválido")

    if not 0 < config.test_fraction < 1:
        raise ValueError("test_fraction inválido")

    if config.walk_forward_folds < 1:
        raise ValueError("walk_forward_folds deve ser positivo")

    if config.min_fold_candles < 1:
        raise ValueError("min_fold_candles deve ser positivo")

    if config.max_parameter_step < 0:
        raise ValueError("max_parameter_step inválido")

    return config


def _normalize_candles(candles):
    if not isinstance(candles, (list, tuple)):
        raise TypeError("candles deve ser uma lista")

    normalized = []
    previous_time = None

    for candle in candles:
        if not isinstance(candle, dict):
            raise ValueError("Candle inválido")

        try:
            open_price = float(candle["open"])
            high = float(candle["high"])
            low = float(candle["low"])
            close = float(candle["close"])
            volume = float(candle.get("volume", 0) or 0)

        except (KeyError, TypeError, ValueError):
            raise ValueError("OHLC do candle inválido")

        values = [
            open_price,
            high,
            low,
            close,
            volume
        ]

        if not all(math.isfinite(value) for value in values):
            raise ValueError("Candle contém valores não finitos")

        if min(open_price, high, low, close) <= 0:
            raise ValueError("Preço do candle deve ser positivo")

        if high < max(open_price, close, low):
            raise ValueError("Máxima do candle inválida")

        if low > min(open_price, close, high):
            raise ValueError("Mínima do candle inválida")

        if volume < 0:
            raise ValueError("Volume negativo")

        candle_time = candle.get("time")

        if candle_time is not None:
            try:
                candle_time = float(candle_time)
            except (TypeError, ValueError):
                raise ValueError("Horário do candle inválido")

            if not math.isfinite(candle_time):
                raise ValueError("Horário não finito")

            if (
                previous_time is not None
                and candle_time <= previous_time
            ):
                raise ValueError(
                    "Candles fora de ordem ou com horário duplicado"
                )

            previous_time = candle_time

        normalized.append({
            "time": candle_time,
            "open": open_price,
            "high": high,
            "low": low,
            "close": close,
            "volume": volume
        })

    return normalized


def _ema(values, period):
    if period <= 0:
        raise ValueError("Período da EMA inválido")

    if len(values) < period:
        return None

    multiplier = 2 / (period + 1)
    current = sum(values[:period]) / period

    for value in values[period:]:
        current = (
            (value - current) * multiplier
            + current
        )

    return current


def _rsi(values, period=14):
    if len(values) <= period:
        return None

    gains = []
    losses = []

    for index in range(1, len(values)):
        difference = values[index] - values[index - 1]

        gains.append(max(difference, 0))
        losses.append(max(-difference, 0))

    average_gain = sum(gains[:period]) / period
    average_loss = sum(losses[:period]) / period

    for index in range(period, len(gains)):
        average_gain = (
            average_gain * (period - 1)
            + gains[index]
        ) / period

        average_loss = (
            average_loss * (period - 1)
            + losses[index]
        ) / period

    if average_loss == 0:
        return 100.0

    relative_strength = average_gain / average_loss

    return 100 - (100 / (1 + relative_strength))


def _atr_pct(candles, period=14):
    if len(candles) <= period:
        return None

    true_ranges = []

    for index in range(1, len(candles)):
        current = candles[index]
        previous = candles[index - 1]

        true_range = max(
            current["high"] - current["low"],
            abs(current["high"] - previous["close"]),
            abs(current["low"] - previous["close"])
        )

        true_ranges.append(true_range)

    if len(true_ranges) < period:
        return None

    atr = sum(true_ranges[-period:]) / period
    last_close = candles[-1]["close"]

    if last_close <= 0:
        return None

    return atr / last_close


def detect_regime(candles):
    data = _normalize_candles(candles)

    if len(data) < MIN_CANDLES:
        return {
            "regime": "indefinido",
            "confidence": 0.0,
            "volatility": None,
            "trend_strength": None
        }

    closes = [candle["close"] for candle in data]

    ema_fast = _ema(closes, 20)
    ema_slow = _ema(closes, 50)

    if ema_fast is None or ema_slow is None:
        return {
            "regime": "indefinido",
            "confidence": 0.0,
            "volatility": None,
            "trend_strength": None
        }

    recent = closes[-20:]
    average_price = sum(recent) / len(recent)

    volatility = (
        statistics.pstdev(recent) / average_price
        if average_price > 0
        else 0.0
    )

    trend_strength = (
        abs(ema_fast - ema_slow) / ema_slow
        if ema_slow > 0
        else 0.0
    )

    if ema_fast < ema_slow and closes[-1] < ema_fast:
        regime = "tendencia_baixa"
        confidence = min(0.95, 0.55 + trend_strength * 20)

    elif ema_fast > ema_slow and closes[-1] > ema_fast:
        regime = "tendencia_alta"
        confidence = min(0.95, 0.55 + trend_strength * 20)

    elif volatility > 0.025:
        regime = "alta_volatilidade"
        confidence = min(0.90, 0.50 + volatility * 10)

    else:
        regime = "lateral"
        confidence = 0.60

    return {
        "regime": regime,
        "confidence": round(confidence, 4),
        "volatility": round(volatility, 6),
        "trend_strength": round(trend_strength, 6)
    }


def generate_strategy_signals(candles):
    data = _normalize_candles(candles)
    count = len(data)

    signals = {
        "trend": [0] * count,
        "mean_reversion": [0] * count,
        "breakout": [0] * count
    }

    if count < MIN_CANDLES:
        return signals

    closes = [candle["close"] for candle in data]

    for i in range(INDICATOR_WARMUP, count):
        history = closes[:i + 1]

        ema_fast = _ema(history, 20)
        ema_slow = _ema(history, 50)
        rsi_value = _rsi(history, 14)

        if (
            ema_fast is None
            or ema_slow is None
            or rsi_value is None
        ):
            continue

        close = closes[i]

        # Tendência.
        if ema_fast > ema_slow and close > ema_fast:
            signals["trend"][i] = 1

        elif ema_fast < ema_slow or close < ema_fast:
            signals["trend"][i] = -1

        # Reversão à média.
        if rsi_value < 30:
            signals["mean_reversion"][i] = 1

        elif rsi_value > 70:
            signals["mean_reversion"][i] = -1

        # Breakout com máxima e mínima de candles anteriores.
        lookback = 20

        if i >= lookback:
            previous_candles = data[i - lookback:i]

            previous_high = max(
                candle["high"]
                for candle in previous_candles
            )

            previous_low = min(
                candle["low"]
                for candle in previous_candles
            )

            if close > previous_high:
                signals["breakout"][i] = 1

            elif close < previous_low:
                signals["breakout"][i] = -1

    return signals


def _intrabar_exit(position, candle, config):
    entry_price = position["entry_price"]

    stop_price = entry_price * (
        1 - config.stop_loss_pct
    )

    target_price = entry_price * (
        1 + config.take_profit_pct
    )

    low = candle["low"]
    high = candle["high"]
    open_price = candle["open"]

    stop_hit = low <= stop_price
    target_hit = high >= target_price

    if not stop_hit and not target_hit:
        return None

    # Se stop e alvo forem atingidos na mesma vela,
    # assume o stop primeiro, de forma conservadora.
    if stop_hit:
        execution_price = min(open_price, stop_price)

        return {
            "reason": "stop_loss",
            "price": execution_price
        }

    execution_price = max(open_price, target_price)

    return {
        "reason": "take_profit",
        "price": execution_price
    }


def _calculate_max_drawdown(equity_curve):
    if not equity_curve:
        return 0.0

    peak = equity_curve[0]
    max_drawdown = 0.0

    for equity in equity_curve:
        if equity > peak:
            peak = equity

        if peak > 0:
            drawdown = (peak - equity) / peak

            if drawdown > max_drawdown:
                max_drawdown = drawdown

    return max_drawdown


def _make_trade_record(
    position,
    exit_price,
    exit_reference_price,
    exit_candle,
    exit_index,
    reason,
    gross_value,
    exit_fee,
    cash
):
    capital = position["capital"]

    net_return = (
        cash / capital - 1
        if capital > 0
        else 0.0
    )

    return {
        "entry_index": position["entry_index"],
        "exit_index": exit_index,
        "entry_time": position["entry_time"],
        "exit_time": exit_candle.get("time"),

        # Preços de referência antes do slippage.
        "entry_reference_price": round(
            position["entry_reference_price"], 12
        ),
        "exit_reference_price": round(
            exit_reference_price, 12
        ),

        # Preços efetivos depois do slippage.
        "entry_price": round(position["entry_price"], 12),
        "exit_price": round(exit_price, 12),

        "capital": round(capital, 12),
        "entry_fee": round(position["entry_fee"], 12),
        "exit_fee": round(exit_fee, 12),
        "gross_exit_value": round(gross_value, 12),
        "net_exit_value": round(cash, 12),
        "return_pct": round(net_return * 100, 8),
        "reason": reason
    }


def backtest_strategy(
    candles,
    signals,
    config=None,
    start_index=50
):
    config = _validate_config(config)
    data = _normalize_candles(candles)

    if not isinstance(signals, (list, tuple)):
        raise TypeError("signals deve ser uma lista")

    if len(signals) != len(data):
        raise ValueError(
            "Quantidade de sinais diferente dos candles"
        )

    count = len(data)

    if count < 2:
        return {
            "trades": [],
            "total_trades": 0,
            "win_rate": 0.0,
            "total_return_pct": 0.0,
            "max_drawdown_pct": 0.0,
            "expectancy": 0.0,
            "profit_factor": 0.0,
            "equity_curve": [1.0]
        }

    start_index = max(
        0,
        min(int(start_index), count - 2)
    )

    cash = 1.0
    quantity = 0.0
    position = None

    trades = []
    equity_curve = [1.0]

    for i in range(start_index, count - 1):
        execution_index = i + 1
        execution_candle = data[execution_index]

        closed_this_candle = False

        # Primeiro verifica stop e alvo.
        if position is not None:
            exit_event = _intrabar_exit(
                position,
                execution_candle,
                config
            )

            if exit_event is not None:
                exit_price = (
                    exit_event["price"]
                    * (1 - config.slippage_rate)
                )

                gross_value = quantity * exit_price
                exit_fee = gross_value * config.fee_rate

                cash = gross_value - exit_fee

                trades.append(
                    _make_trade_record(
                        position,
                        exit_price,
                        exit_event["price"],
                        execution_candle,
                        execution_index,
                        exit_event["reason"],
                        gross_value,
                        exit_fee,
                        cash
                    )
                )

                quantity = 0.0
                position = None
                closed_this_candle = True

        # Sinal calculado no fechamento do candle i.
        # Execução na abertura do candle seguinte.
        if position is not None and not closed_this_candle:
            signal = signals[i]

            if signal < 0:
                exit_price = (
                    execution_candle["open"]
                    * (1 - config.slippage_rate)
                )

                gross_value = quantity * exit_price
                exit_fee = gross_value * config.fee_rate

                cash = gross_value - exit_fee

                trades.append(
                    _make_trade_record(
                        position,
                        exit_price,
                        execution_candle["open"],
                        execution_candle,
                        execution_index,
                        "signal_exit",
                        gross_value,
                        exit_fee,
                        cash
                    )
                )

                quantity = 0.0
                position = None
                closed_this_candle = True

        # Entrada somente quando não houve fechamento.
        if (
            quantity == 0
            and not closed_this_candle
            and signals[i] > 0
        ):
            entry_price = (
                execution_candle["open"]
                * (1 + config.slippage_rate)
            )

            capital = cash
            entry_fee = capital * config.fee_rate
            available_cash = capital - entry_fee

            if entry_price > 0 and available_cash > 0:
                quantity = available_cash / entry_price

                position = {
                    "entry_reference_price": execution_candle["open"],
                    "entry_price": entry_price,
                    "entry_index": execution_index,
                    "entry_time": execution_candle.get("time"),
                    "entry_fee": entry_fee,
                    "capital": capital
                }

                cash = 0.0

        # Patrimônio marcado a mercado.
        if position is not None:
            equity = quantity * execution_candle["close"]
        else:
            equity = cash

        equity_curve.append(equity)

    # Fecha posição restante no último fechamento.
    if position is not None:
        last_index = count - 1
        last_candle = data[last_index]

        exit_price = (
            last_candle["close"]
            * (1 - config.slippage_rate)
        )

        gross_value = quantity * exit_price
        exit_fee = gross_value * config.fee_rate

        cash = gross_value - exit_fee

        trades.append(
            _make_trade_record(
                position,
                exit_price,
                last_candle["close"],
                last_candle,
                last_index,
                "end_of_test",
                gross_value,
                exit_fee,
                cash
            )
        )

        quantity = 0.0
        position = None

        equity_curve[-1] = cash

    total_trades = len(trades)

    winning_trades = [
        trade for trade in trades
        if trade["return_pct"] > 0
    ]

    losing_trades = [
        trade for trade in trades
        if trade["return_pct"] < 0
    ]

    win_rate = (
        len(winning_trades) / total_trades
        if total_trades
        else 0.0
    )

    returns = [
        trade["return_pct"] / 100
        for trade in trades
    ]

    expectancy = (
        sum(returns) / len(returns)
        if returns
        else 0.0
    )

    gross_profit = sum(
        trade["return_pct"]
        for trade in winning_trades
    )

    gross_loss = abs(sum(
        trade["return_pct"]
        for trade in losing_trades
    ))

    if gross_loss > 0:
        profit_factor = gross_profit / gross_loss
    elif gross_profit > 0:
        profit_factor = float("inf")
    else:
        profit_factor = 0.0

    total_return_pct = (
        (equity_curve[-1] - 1.0) * 100
    )

    max_drawdown_pct = (
        _calculate_max_drawdown(equity_curve) * 100
    )

    return {
        "trades": trades,
        "total_trades": total_trades,
        "win_rate": round(win_rate * 100, 4),
        "total_return_pct": round(total_return_pct, 4),
        "max_drawdown_pct": round(max_drawdown_pct, 4),
        "expectancy": round(expectancy, 8),
        "profit_factor": round(profit_factor, 4),
        "equity_curve": equity_curve
    }


def _walk_forward_evaluation(candles, signals, config):
    data = _normalize_candles(candles)
    count = len(data)

    if count < MIN_CANDLES:
        return {
            "approved": False,
            "reason": "candles_insuficientes",
            "folds": [],
            "total_trades": 0,
            "max_drawdown_pct": 0.0,
            "max_fold_drawdown_pct": 0.0,
            "expectancy": 0.0,
            "profit_factor": 0.0,
            "equity_curve": [1.0]
        }

    test_start = int(
        count * (1 - config.test_fraction)
    )

    test_start = max(
        INDICATOR_WARMUP + 1,
        test_start
    )

    test_length = count - test_start
    fold_count = config.walk_forward_folds

    if test_length < fold_count * config.min_fold_candles:
        return {
            "approved": False,
            "reason": "janela_walk_forward_insuficiente",
            "folds": [],
            "total_trades": 0,
            "max_drawdown_pct": 0.0,
            "max_fold_drawdown_pct": 0.0,
            "expectancy": 0.0,
            "profit_factor": 0.0,
            "equity_curve": [1.0]
        }

    fold_size = test_length // fold_count

    folds = []
    all_returns = []

    compounded_equity = 1.0
    combined_curve = [1.0]

    max_fold_drawdown_pct = 0.0

    for fold_index in range(fold_count):
        begin = test_start + fold_index * fold_size

        if fold_index == fold_count - 1:
            end = count
        else:
            end = begin + fold_size

        if end - begin < config.min_fold_candles:
            continue

        warmup_start = max(
            0,
            begin - INDICATOR_WARMUP
        )

        fold_candles = data[warmup_start:end]
        fold_signals = signals[warmup_start:end]

        local_begin = begin - warmup_start

        # Usa o sinal do candle anterior para executar
        # na abertura do primeiro candle do fold.
        local_start = max(
            0,
            local_begin - 1
        )

        result = backtest_strategy(
            fold_candles,
            fold_signals,
            config=config,
            start_index=local_start
        )

        fold_curve = result.get(
            "equity_curve",
            [1.0]
        )

        fold_drawdown = result.get(
            "max_drawdown_pct",
            0.0
        )

        max_fold_drawdown_pct = max(
            max_fold_drawdown_pct,
            fold_drawdown
        )

        # Composição do patrimônio entre folds.
        for point in fold_curve[1:]:
            combined_curve.append(
                compounded_equity * point
            )

        compounded_equity *= (
            fold_curve[-1]
            if fold_curve
            else 1.0
        )

        trades = result.get("trades", [])

        fold_returns = [
            trade["return_pct"] / 100
            for trade in trades
        ]

        all_returns.extend(fold_returns)

        # Converte índices locais para índices absolutos
        # do conjunto original de candles.
        trade_audit = []

        for trade in trades:
            audited_trade = dict(trade)

            audited_trade["entry_index"] = (
                warmup_start + trade["entry_index"]
            )

            audited_trade["exit_index"] = (
                warmup_start + trade["exit_index"]
            )

            trade_audit.append(audited_trade)

        folds.append({
            "fold": fold_index + 1,
            "start_index": begin,
            "end_index": end,
            "start_time": data[begin].get("time"),
            "end_time": data[end - 1].get("time"),

            "warmup_start_index": warmup_start,

            "execution_start_index": begin,
            "execution_end_index": end - 1,

            "signal_start_index": max(0, begin - 1),
            "last_signal_index": max(begin - 1, end - 2),

            "execution_window": {
                "warmup_start_index": warmup_start,

                "first_signal_index": max(0, begin - 1),
                "last_signal_index": max(begin - 1, end - 2),

                "first_execution_index": begin,
                "last_execution_index": end - 1,

                "first_execution_time": data[begin].get("time"),
                "last_execution_time": data[end - 1].get("time")
            },

            "candles": end - begin,
            "total_trades": result["total_trades"],
            "win_rate": result["win_rate"],
            "return_pct": result["total_return_pct"],
            "max_drawdown_pct": fold_drawdown,
            "expectancy": result["expectancy"],
            "profit_factor": result["profit_factor"],

            "approved": (
                result["total_trades"] > 0
                and result["total_return_pct"] > 0
                and result["max_drawdown_pct"]
                    <= config.max_drawdown_limit * 100
                and result["expectancy"]
                    > config.min_expectancy
            ),

            # Auditoria individual das operações.
            "trade_audit": trade_audit
        })

    total_trades = sum(
        fold["total_trades"]
        for fold in folds
    )

    positive_folds = sum(
        1 for fold in folds
        if fold["return_pct"] > 0
    )

    folds_with_trades = sum(
        1 for fold in folds
        if fold["total_trades"] > 0
    )

    expectancy = (
        sum(all_returns) / len(all_returns)
        if all_returns
        else 0.0
    )

    winning_returns = [
        value for value in all_returns
        if value > 0
    ]

    losing_returns = [
        value for value in all_returns
        if value < 0
    ]

    gross_profit = sum(winning_returns)
    gross_loss = abs(sum(losing_returns))

    if gross_loss > 0:
        profit_factor = gross_profit / gross_loss
    elif gross_profit > 0:
        profit_factor = float("inf")
    else:
        profit_factor = 0.0

    max_drawdown = (
        _calculate_max_drawdown(combined_curve) * 100
    )

    enough_trades = (
        total_trades >= config.min_backtest_trades
    )

    enough_positive_folds = positive_folds >= 2
    enough_active_folds = folds_with_trades >= 2

    acceptable_drawdown = (
        max_drawdown
        <= config.max_drawdown_limit * 100
    )

    positive_expectancy = (
        expectancy > config.min_expectancy
    )

    approved = all([
        enough_trades,
        enough_positive_folds,
        enough_active_folds,
        acceptable_drawdown,
        positive_expectancy
    ])

    if approved:
        reason = "criterios_aprovados"
    elif not enough_trades:
        reason = "amostra_insuficiente"
    elif not enough_positive_folds:
        reason = "folds_positivos_insuficientes"
    elif not enough_active_folds:
        reason = "operacoes_distribuidas_insuficientes"
    elif not acceptable_drawdown:
        reason = "drawdown_acima_do_limite"
    else:
        reason = "expectancy_insuficiente"

    return {
        "approved": approved,
        "reason": reason,
        "folds": folds,
        "total_trades": total_trades,
        "positive_folds": positive_folds,
        "folds_with_trades": folds_with_trades,
        "max_drawdown_pct": round(max_drawdown, 4),
        "max_fold_drawdown_pct": round(
            max_fold_drawdown_pct,
            4
        ),
        "drawdown_method": "curva_composta",
        "total_return_pct": round(
            (compounded_equity - 1) * 100,
            4
        ),
        "expectancy": round(expectancy, 8),
        "profit_factor": round(profit_factor, 4),
        "equity_curve": combined_curve,
        "parameter_optimization": False
    }


def evaluate_strategies(candles, config=None):
    config = _validate_config(config)
    data = _normalize_candles(candles)

    if len(data) < MIN_CANDLES:
        return {
            "engine_version": ENGINE_VERSION,
            "approved": False,
            "reason": "candles_insuficientes",
            "strategies": {},
            "best_strategy": None
        }

    signals = generate_strategy_signals(data)
    strategy_results = {}

    for strategy_name, strategy_signals in signals.items():
        walk_forward = _walk_forward_evaluation(
            data,
            strategy_signals,
            config
        )

        strategy_results[strategy_name] = {
            "approved": walk_forward["approved"],
            "reason": walk_forward["reason"],
            "total_trades": walk_forward["total_trades"],

            "positive_folds": walk_forward.get(
                "positive_folds", 0
            ),

            "folds_with_trades": walk_forward.get(
                "folds_with_trades", 0
            ),

            "total_return_pct": walk_forward.get(
                "total_return_pct", 0.0
            ),

            "max_drawdown_pct": walk_forward[
                "max_drawdown_pct"
            ],

            "max_fold_drawdown_pct": walk_forward.get(
                "max_fold_drawdown_pct", 0.0
            ),

            "expectancy": walk_forward["expectancy"],
            "profit_factor": walk_forward["profit_factor"],

            "drawdown_method": walk_forward.get(
                "drawdown_method", "curva_composta"
            ),

            "folds": walk_forward["folds"],

            "equity_curve": walk_forward.get(
                "equity_curve", [1.0]
            ),

            "parameter_optimization": False
        }

    approved_strategies = [
        (name, result)
        for name, result in strategy_results.items()
        if result["approved"]
    ]

    best_strategy = None

    if approved_strategies:
        approved_strategies.sort(
            key=lambda item: (
                item[1]["expectancy"],
                item[1]["total_return_pct"],
                -item[1]["max_drawdown_pct"]
            ),
            reverse=True
        )

        best_strategy = approved_strategies[0][0]

    return {
        "engine_version": ENGINE_VERSION,

        "approved": best_strategy is not None,

        "reason": (
            "estrategia_aprovada"
            if best_strategy
            else "nenhuma_estrategia_aprovada"
        ),

        "strategies": strategy_results,
        "best_strategy": best_strategy,
        "parameter_optimization": False,

        "validation": {
            "method": "walk_forward",
            "folds": config.walk_forward_folds,
            "minimum_trades": config.min_backtest_trades,
            "minimum_positive_folds": 2,
            "minimum_active_folds": 2,

            "maximum_drawdown_pct": (
                config.max_drawdown_limit * 100
            ),

            "minimum_expectancy": config.min_expectancy
        }
    }


def adaptive_decision(candles, config=None):
    config = _validate_config(config)
    data = _normalize_candles(candles)

    regime = detect_regime(data)

    if len(data) < MIN_CANDLES:
        return {
            "engine_version": ENGINE_VERSION,
            "decision": "NEUTRO",
            "reason": "candles_insuficientes",
            "regime": regime,
            "strategy": None,
            "confidence": 0.0,
            "approved": False
        }

    evaluation = evaluate_strategies(
        data,
        config
    )

    if not evaluation["approved"]:
        return {
            "engine_version": ENGINE_VERSION,
            "decision": "NEUTRO",
            "reason": evaluation["reason"],
            "regime": regime,
            "strategy": None,
            "confidence": 0.0,
            "approved": False,
            "evaluation": evaluation
        }

    best_strategy = evaluation["best_strategy"]

    strategy_signals = generate_strategy_signals(data)

    latest_signal = strategy_signals[
        best_strategy
    ][-1]

    if latest_signal > 0:
        decision = "COMPRA"
    elif latest_signal < 0:
        decision = "VENDA"
    else:
        decision = "NEUTRO"

    best_result = evaluation[
        "strategies"
    ][best_strategy]

    confidence = min(
        0.95,
        max(
            0.0,
            best_result["expectancy"] * 10
        )
    )

    return {
        "engine_version": ENGINE_VERSION,
        "decision": decision,

        "reason": (
            "estrategia_validada"
            if decision != "NEUTRO"
            else "sem_sinal_atual"
        ),

        "regime": regime,
        "strategy": best_strategy,
        "confidence": round(confidence, 4),
        "approved": True,
        "evaluation": evaluation
    }
