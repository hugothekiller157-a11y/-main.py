
"""
AutoTrader IA 5.9.1 — Motor Adaptativo com auditoria e diagnóstico.

Módulo exclusivamente analítico/simulador.
- Não envia ordens e não integra com corretoras ou carteiras.
- Não altera saldos e não habilita operações reais.
- Backtest long-only, sem alavancagem.
- Indicadores e sinais usam somente candles disponíveis até cada índice.
- Entradas são simuladas na abertura do candle seguinte ao sinal.
- Stops/alvos são avaliados por OHLC, inclusive no candle de entrada.
- Gaps são tratados conservadoramente; stop tem prioridade se stop e alvo
  forem tocados no mesmo candle.
- Validação walk-forward com patrimônio composto e auditoria de trades.
- A descoberta de oportunidades é separada da aprovação histórica.
- Critérios: mínimo 6 operações, 2 folds positivos de 3,
  2 folds ativos de 3 e drawdown máximo de 12%.
- Expectativa positiva obrigatória.
- Retorno acumulado positivo NÃO é obrigatório.

Compatibilidade pública mantida: EngineConfig, detect_regime,
generate_strategy_signals, backtest_strategy, evaluate_strategies e
adaptive_decision.
"""

from dataclasses import dataclass
import math
import statistics

ENGINE_VERSION = "5.9.1"
MIN_CANDLES = 180
MIN_TEST_CANDLES = 60
INDICATOR_WARMUP = 50


@dataclass
class EngineConfig:
    fee_rate: float = 0.0026
    slippage_rate: float = 0.0005

    # Critérios de aprovação atualizados.
    min_backtest_trades: int = 6
    min_positive_folds: int = 2
    min_active_folds: int = 2

    max_drawdown_limit: float = 0.12
    min_expectancy: float = 0.0

    stop_loss_pct: float = 0.02
    take_profit_pct: float = 0.04

    test_fraction: float = 0.60
    walk_forward_folds: int = 3
    min_fold_candles: int = 30

    # Mantido por compatibilidade com configurações anteriores.
    max_parameter_step: float = 0.10


def _validate_config(config=None):
    if config is None:
        config = EngineConfig()

    if not isinstance(config, EngineConfig):
        raise TypeError("config deve ser uma instância de EngineConfig")

    numeric_values = (
        config.fee_rate,
        config.slippage_rate,
        config.max_drawdown_limit,
        config.min_expectancy,
        config.stop_loss_pct,
        config.take_profit_pct,
        config.test_fraction,
        config.max_parameter_step,
    )

    try:
        finite = all(
            math.isfinite(float(value))
            for value in numeric_values
        )
    except (TypeError, ValueError, OverflowError):
        finite = False

    if not finite:
        raise ValueError("Configuração contém valor não finito")

    integer_values = (
        config.min_backtest_trades,
        config.min_positive_folds,
        config.min_active_folds,
        config.walk_forward_folds,
        config.min_fold_candles,
    )

    if any(
        isinstance(value, bool) or not isinstance(value, int)
        for value in integer_values
    ):
        raise ValueError("Parâmetros de quantidade devem ser inteiros")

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

    if not 1 <= config.min_positive_folds <= config.walk_forward_folds:
        raise ValueError(
            "min_positive_folds deve estar entre 1 e walk_forward_folds"
        )

    if not 1 <= config.min_active_folds <= config.walk_forward_folds:
        raise ValueError(
            "min_active_folds deve estar entre 1 e walk_forward_folds"
        )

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
            op = float(candle["open"])
            high = float(candle["high"])
            low = float(candle["low"])
            close = float(candle["close"])
            volume = float(candle.get("volume", 0) or 0)
        except (KeyError, TypeError, ValueError, OverflowError):
            raise ValueError("OHLC do candle inválido")

        if not all(
            math.isfinite(value)
            for value in (op, high, low, close, volume)
        ):
            raise ValueError("Candle contém valores não finitos")

        if min(op, high, low, close) <= 0:
            raise ValueError("Preço do candle deve ser positivo")

        if high < max(op, close, low) or low > min(op, close, high):
            raise ValueError("Máxima ou mínima do candle inválida")

        if volume < 0:
            raise ValueError("Volume negativo")

        candle_time = candle.get("time")

        if candle_time is not None:
            try:
                candle_time = float(candle_time)
            except (TypeError, ValueError, OverflowError):
                raise ValueError("Horário do candle inválido")

            if not math.isfinite(candle_time):
                raise ValueError("Horário não finito")

            if previous_time is not None and candle_time <= previous_time:
                raise ValueError(
                    "Candles fora de ordem ou com horário duplicado"
                )

            previous_time = candle_time

        normalized.append({
            "time": candle_time,
            "open": op,
            "high": high,
            "low": low,
            "close": close,
            "volume": volume,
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
        current += (value - current) * multiplier

    return current


def _rsi(values, period=14):
    if len(values) <= period:
        return None

    gains, losses = [], []

    for i in range(1, len(values)):
        change = values[i] - values[i - 1]
        gains.append(max(change, 0.0))
        losses.append(max(-change, 0.0))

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
        return 50.0 if avg_gain == 0 else 100.0

    if avg_gain == 0:
        return 0.0

    rs = avg_gain / avg_loss
    return 100 - (100 / (1 + rs))


def _atr_pct(candles, period=14):
    if len(candles) <= period:
        return None

    ranges = []

    for i in range(1, len(candles)):
        cur, prev = candles[i], candles[i - 1]

        ranges.append(max(
            cur["high"] - cur["low"],
            abs(cur["high"] - prev["close"]),
            abs(cur["low"] - prev["close"]),
        ))

    atr = sum(ranges[-period:]) / period

    return (
        atr / candles[-1]["close"]
        if candles[-1]["close"] > 0
        else None
    )


def _indicator_snapshot(data, index):
    """Calcula indicadores usando exclusivamente candles [0:index]."""
    history = data[:index + 1]
    closes = [c["close"] for c in history]

    return {
        "ema_fast": _ema(closes, 20),
        "ema_slow": _ema(closes, 50),
        "rsi": _rsi(closes, 14),
    }


def detect_regime(candles):
    data = _normalize_candles(candles)

    if len(data) < MIN_CANDLES:
        return {
            "regime": "indefinido",
            "confidence": 0.0,
            "volatility": None,
            "trend_strength": None,
        }

    closes = [c["close"] for c in data]

    fast = _ema(closes, 20)
    slow = _ema(closes, 50)

    recent = closes[-20:]
    avg = sum(recent) / len(recent)

    volatility = (
        statistics.pstdev(recent) / avg
        if avg > 0
        else 0.0
    )

    strength = abs(fast - slow) / slow if slow > 0 else 0.0

    if fast < slow and closes[-1] < fast:
        regime = "tendencia_baixa"
        confidence = min(0.95, 0.55 + strength * 20)

    elif fast > slow and closes[-1] > fast:
        regime = "tendencia_alta"
        confidence = min(0.95, 0.55 + strength * 20)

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
        "trend_strength": round(strength, 6),
    }


def generate_strategy_signals(candles):
    """
    Gera eventos, não estados persistentes:
    +1 entrada, -1 saída, 0 nada.

    trend: cruzamento/retomada de tendência; saída quando a condição deixa
    de existir.

    mean_reversion: RSI cruza para baixo de 30; saída ao recuperar 50.

    breakout: rompimento confirmado do topo de 20 candles; saída abaixo
    da EMA20.

    Todas as comparações são causais.
    """
    data = _normalize_candles(candles)
    n = len(data)

    signals = {
        "trend": [0] * n,
        "mean_reversion": [0] * n,
        "breakout": [0] * n,
    }

    if n < MIN_CANDLES:
        return signals

    closes = [c["close"] for c in data]

    trend_active = False
    mr_active = False
    breakout_active = False
    previous_rsi = None

    for i in range(INDICATOR_WARMUP, n):
        snap = _indicator_snapshot(data, i)

        fast = snap["ema_fast"]
        slow = snap["ema_slow"]
        rsi = snap["rsi"]

        if fast is None or slow is None or rsi is None:
            continue

        close = closes[i]

        trend_ok = fast > slow and close > fast

        if trend_ok and not trend_active:
            signals["trend"][i] = 1
            trend_active = True

        elif not trend_ok and trend_active:
            signals["trend"][i] = -1
            trend_active = False

        if previous_rsi is not None:
            if rsi < 30 and previous_rsi >= 30 and not mr_active:
                signals["mean_reversion"][i] = 1
                mr_active = True

            elif rsi >= 50 and mr_active:
                signals["mean_reversion"][i] = -1
                mr_active = False

        previous_rsi = rsi

        if i >= 20:
            prior = data[i - 20:i]
            prior_high = max(c["high"] for c in prior)

            breakout_ok = close > prior_high

            if breakout_ok and not breakout_active:
                signals["breakout"][i] = 1
                breakout_active = True

            elif (
                not breakout_ok
                and breakout_active
                and close < fast
            ):
                signals["breakout"][i] = -1
                breakout_active = False

    return signals


def _intrabar_exit(position, candle, config):
    """Stop prioritário; gap de stop usa abertura, alvo não ganha melhoria."""
    entry = position["entry_price"]

    stop = entry * (1 - config.stop_loss_pct)
    target = entry * (1 + config.take_profit_pct)

    op = candle["open"]
    low = candle["low"]
    high = candle["high"]

    stop_hit = low <= stop
    target_hit = high >= target

    if not stop_hit and not target_hit:
        return None

    if stop_hit:
        return {
            "reason": "stop_loss",
            "price": min(op, stop),
        }

    return {
        "reason": "take_profit",
        "price": target,
    }


def _calculate_max_drawdown(equity_curve):
    if not equity_curve:
        return 0.0

    peak = equity_curve[0]
    maximum = 0.0

    for equity in equity_curve:
        if equity > peak:
            peak = equity

        if peak > 0:
            maximum = max(
                maximum,
                (peak - equity) / peak,
            )

    return maximum


def _make_trade_record(
    position,
    exit_price,
    exit_reference_price,
    exit_candle,
    exit_index,
    reason,
    gross_value,
    exit_fee,
    cash,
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
        "entry_reference_price": round(
            position["entry_reference_price"], 12
        ),
        "exit_reference_price": round(
            exit_reference_price, 12
        ),
        "entry_price": round(position["entry_price"], 12),
        "exit_price": round(exit_price, 12),
        "capital": round(capital, 12),
        "entry_fee": round(position["entry_fee"], 12),
        "exit_fee": round(exit_fee, 12),
        "gross_exit_value": round(gross_value, 12),
        "net_exit_value": round(cash, 12),
        "return_pct": round(net_return * 100, 8),
        "reason": reason,
    }


def backtest_strategy(candles, signals, config=None, start_index=50):
    config = _validate_config(config)
    data = _normalize_candles(candles)

    if not isinstance(signals, (list, tuple)):
        raise TypeError("signals deve ser uma lista")

    if len(signals) != len(data):
        raise ValueError("Quantidade de sinais diferente dos candles")

    if any(
        isinstance(s, bool)
        or not isinstance(s, (int, float))
        or not math.isfinite(float(s))
        for s in signals
    ):
        raise ValueError("Sinais devem ser números finitos")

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
            "equity_curve": [1.0],
        }

    try:
        start_index = int(start_index)
    except (TypeError, ValueError, OverflowError):
        raise ValueError("start_index inválido")

    start_index = max(0, min(start_index, count - 2))

    cash = 1.0
    quantity = 0.0
    position = None

    trades = []
    equity_curve = [1.0]

    def close_position(reference, candle, index, reason):
        nonlocal cash, quantity, position

        if position is None or quantity <= 0:
            return

        exit_price = reference * (1 - config.slippage_rate)
        gross = quantity * exit_price
        fee = gross * config.fee_rate
        cash = gross - fee

        trades.append(_make_trade_record(
            position,
            exit_price,
            reference,
            candle,
            index,
            reason,
            gross,
            fee,
            cash,
        ))

        quantity = 0.0
        position = None

    for signal_index in range(start_index, count - 1):
        execution_index = signal_index + 1
        candle = data[execution_index]

        closed_this_candle = False

        if position is not None:
            event = _intrabar_exit(position, candle, config)

            if event is not None:
                close_position(
                    event["price"],
                    candle,
                    execution_index,
                    event["reason"],
                )
                closed_this_candle = True

            elif signals[signal_index] < 0:
                close_position(
                    candle["open"],
                    candle,
                    execution_index,
                    "signal_exit",
                )
                closed_this_candle = True

        if (
            position is None
            and quantity == 0
            and not closed_this_candle
            and signals[signal_index] > 0
        ):
            reference_entry = candle["open"]

            entry_price = (
                reference_entry * (1 + config.slippage_rate)
            )

            capital = cash
            entry_fee = capital * config.fee_rate
            available = capital - entry_fee

            if entry_price > 0 and available > 0:
                quantity = available / entry_price

                position = {
                    "entry_reference_price": reference_entry,
                    "entry_price": entry_price,
                    "entry_index": execution_index,
                    "entry_time": candle.get("time"),
                    "entry_fee": entry_fee,
                    "capital": capital,
                }

                cash = 0.0

                entry_event = _intrabar_exit(
                    position,
                    candle,
                    config,
                )

                if entry_event is not None:
                    close_position(
                        entry_event["price"],
                        candle,
                        execution_index,
                        entry_event["reason"],
                    )
                    closed_this_candle = True

        # Patrimônio de liquidação conservador:
        # inclui slippage e taxa de saída.
        if position is not None:
            liquidation = (
                quantity
                * candle["close"]
                * (1 - config.slippage_rate)
                * (1 - config.fee_rate)
            )

            equity_curve.append(liquidation)

        else:
            equity_curve.append(cash)

    if position is not None:
        last_index = count - 1
        last = data[last_index]

        close_position(
            last["close"],
            last,
            last_index,
            "end_of_test",
        )

        equity_curve[-1] = cash

    total = len(trades)

    winners = [
        trade for trade in trades
        if trade["return_pct"] > 0
    ]

    losers = [
        trade for trade in trades
        if trade["return_pct"] < 0
    ]

    win_rate = len(winners) / total if total else 0.0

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
        for trade in winners
    )

    gross_loss = abs(sum(
        trade["return_pct"]
        for trade in losers
    ))

    profit_factor = (
        gross_profit / gross_loss
        if gross_loss > 0
        else (
            float("inf")
            if gross_profit > 0
            else 0.0
        )
    )

    return {
        "trades": trades,
        "total_trades": total,
        "win_rate": round(win_rate * 100, 4),
        "total_return_pct": round(
            (equity_curve[-1] - 1) * 100,
            4,
        ),
        "max_drawdown_pct": round(
            _calculate_max_drawdown(equity_curve) * 100,
            4,
        ),
        "expectancy": round(expectancy, 8),
        "profit_factor": round(profit_factor, 4),
        "equity_curve": equity_curve,
    }


def _empty_walk_forward(reason):
    return {
        "approved": False,
        "reason": reason,
        "checks": {},
        "folds": [],
        "total_trades": 0,
        "positive_folds": 0,
        "folds_with_trades": 0,
        "max_drawdown_pct": 0.0,
        "max_fold_drawdown_pct": 0.0,
        "expectancy": 0.0,
        "profit_factor": 0.0,
        "total_return_pct": 0.0,
        "equity_curve": [1.0],
        "drawdown_method": "curva_composta",
        "parameter_optimization": False,
    }


def _walk_forward_evaluation(candles, signals, config):
    data = _normalize_candles(candles)
    count = len(data)

    if len(signals) != count:
        raise ValueError("Quantidade de sinais diferente dos candles")

    if count < MIN_CANDLES:
        return _empty_walk_forward("candles_insuficientes")

    test_start = max(
        INDICATOR_WARMUP + 1,
        int(count * (1 - config.test_fraction)),
    )

    test_length = count - test_start
    fold_count = config.walk_forward_folds

    if test_length < fold_count * config.min_fold_candles:
        return _empty_walk_forward(
            "janela_walk_forward_insuficiente"
        )

    fold_size = test_length // fold_count

    folds = []
    all_returns = []

    compounded_equity = 1.0
    combined_curve = [1.0]
    max_fold_dd = 0.0

    for fold_index in range(fold_count):
        begin = test_start + fold_index * fold_size

        end = (
            count
            if fold_index == fold_count - 1
            else begin + fold_size
        )

        if end - begin < config.min_fold_candles:
            continue

        warmup_start = max(
            0,
            begin - INDICATOR_WARMUP,
        )

        local_begin = begin - warmup_start

        fold_candles = data[warmup_start:end]
        fold_signals = signals[warmup_start:end]

        result = backtest_strategy(
            fold_candles,
            fold_signals,
            config=config,
            start_index=max(0, local_begin - 1),
        )

        curve = result.get("equity_curve") or [1.0]
        fold_dd = result.get("max_drawdown_pct", 0.0)

        max_fold_dd = max(max_fold_dd, fold_dd)

        for point in curve[1:]:
            combined_curve.append(
                compounded_equity * point
            )

        compounded_equity *= curve[-1]

        audited = []

        for trade in result.get("trades", []):
            item = dict(trade)

            item["entry_index"] += warmup_start
            item["exit_index"] += warmup_start

            if not (
                begin <= item["entry_index"] < end
                and begin <= item["exit_index"] < end
            ):
                raise RuntimeError(
                    "Trade fora da janela de execução do fold"
                )

            audited.append(item)
            all_returns.append(
                item["return_pct"] / 100
            )

        approved_fold = (
            result["total_trades"] > 0
            and result["total_return_pct"] > 0
            and fold_dd <= config.max_drawdown_limit * 100
            and result["expectancy"] > config.min_expectancy
        )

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
                "last_execution_time": data[end - 1].get("time"),
            },
            "candles": end - begin,
            "total_trades": result["total_trades"],
            "win_rate": result["win_rate"],
            "return_pct": result["total_return_pct"],
            "max_drawdown_pct": fold_dd,
            "expectancy": result["expectancy"],
            "profit_factor": result["profit_factor"],
            "approved": approved_fold,
            "trade_audit": audited,
        })

    total_trades = sum(
        fold["total_trades"]
        for fold in folds
    )

    positive_folds = sum(
        fold["return_pct"] > 0
        for fold in folds
    )

    active_folds = sum(
        fold["total_trades"] > 0
        for fold in folds
    )

    expectancy = (
        sum(all_returns) / len(all_returns)
        if all_returns
        else 0.0
    )

    wins = sum(
        value for value in all_returns
        if value > 0
    )

    losses = abs(sum(
        value for value in all_returns
        if value < 0
    ))

    profit_factor = (
        wins / losses
        if losses > 0
        else (
            float("inf")
            if wins > 0
            else 0.0
        )
    )

    max_dd = (
        _calculate_max_drawdown(combined_curve) * 100
    )

    total_return_pct = (
        compounded_equity - 1
    ) * 100

    # Critérios de aprovação.
    # O retorno acumulado é calculado e informado,
    # mas NÃO participa da aprovação.
    checks = {
        "enough_trades": (
            total_trades >= config.min_backtest_trades
        ),
        "enough_positive_folds": (
            positive_folds >= config.min_positive_folds
        ),
        "enough_active_folds": (
            active_folds >= config.min_active_folds
        ),
        "acceptable_drawdown": (
            max_dd <= config.max_drawdown_limit * 100
        ),
        "positive_expectancy": (
            expectancy > config.min_expectancy
        ),
    }

    approved = all(checks.values())

    if approved:
        reason = "criterios_aprovados"

    elif not checks["enough_trades"]:
        reason = "amostra_insuficiente"

    elif not checks["enough_positive_folds"]:
        reason = "folds_positivos_insuficientes"

    elif not checks["enough_active_folds"]:
        reason = "operacoes_distribuidas_insuficientes"

    elif not checks["acceptable_drawdown"]:
        reason = "drawdown_acima_do_limite"

    else:
        reason = "expectancy_insuficiente"

    return {
        "approved": approved,
        "reason": reason,
        "checks": checks,
        "folds": folds,
        "total_trades": total_trades,
        "positive_folds": positive_folds,
        "folds_with_trades": active_folds,
        "max_drawdown_pct": round(max_dd, 4),
        "max_fold_drawdown_pct": round(max_fold_dd, 4),
        "drawdown_method": "curva_composta",
        "total_return_pct": round(total_return_pct, 4),
        "positive_total_return_observed": total_return_pct > 0,
        "expectancy": round(expectancy, 8),
        "profit_factor": round(profit_factor, 4),
        "equity_curve": combined_curve,
        "parameter_optimization": False,
    }


def _signal_diagnostics(signals):
    diagnostics = {}

    for name, values in signals.items():
        buys = [
            i for i, value in enumerate(values)
            if value > 0
        ]

        exits = [
            i for i, value in enumerate(values)
            if value < 0
        ]

        diagnostics[name] = {
            "buy_signals": len(buys),
            "exit_signals": len(exits),
            "last_buy_index": buys[-1] if buys else None,
            "last_exit_index": exits[-1] if exits else None,
            "latest_signal": (
                "COMPRA"
                if values and values[-1] > 0
                else (
                    "SAIDA"
                    if values and values[-1] < 0
                    else "NEUTRO"
                )
            ),
        }

    return diagnostics


def evaluate_strategies(candles, config=None):
    config = _validate_config(config)
    data = _normalize_candles(candles)

    if len(data) < MIN_CANDLES:
        return {
            "engine_version": ENGINE_VERSION,
            "approved": False,
            "reason": "candles_insuficientes",
            "strategies": {},
            "best_strategy": None,
            "signal_diagnostics": {},
        }

    signals = generate_strategy_signals(data)
    results = {}

    for name, values in signals.items():
        wf = _walk_forward_evaluation(
            data,
            values,
            config,
        )

        results[name] = {
            "approved": wf["approved"],
            "reason": wf["reason"],
            "total_trades": wf["total_trades"],
            "positive_folds": wf.get("positive_folds", 0),
            "folds_with_trades": wf.get("folds_with_trades", 0),
            "total_return_pct": wf.get("total_return_pct", 0.0),
            "positive_total_return_observed": wf.get(
                "positive_total_return_observed",
                False,
            ),
            "max_drawdown_pct": wf["max_drawdown_pct"],
            "max_fold_drawdown_pct": wf.get(
                "max_fold_drawdown_pct",
                0.0,
            ),
            "expectancy": wf["expectancy"],
            "profit_factor": wf["profit_factor"],
            "drawdown_method": wf.get(
                "drawdown_method",
                "curva_composta",
            ),
            "folds": wf["folds"],
            "equity_curve": wf.get(
                "equity_curve",
                [1.0],
            ),
            "validation_checks": wf.get("checks", {}),
            "parameter_optimization": False,
        }

    approved = [
        (name, result)
        for name, result in results.items()
        if result["approved"]
    ]

    approved.sort(
        key=lambda item: (
            item[1]["expectancy"],
            item[1]["total_return_pct"],
            -item[1]["max_drawdown_pct"],
        ),
        reverse=True,
    )

    best = approved[0][0] if approved else None

    return {
        "engine_version": ENGINE_VERSION,
        "approved": best is not None,
        "reason": (
            "estrategia_aprovada"
            if best
            else "nenhuma_estrategia_aprovada"
        ),
        "strategies": results,
        "best_strategy": best,
        "signal_diagnostics": _signal_diagnostics(signals),
        "parameter_optimization": False,
        "validation": {
            "method": "walk_forward",
            "folds": config.walk_forward_folds,
            "minimum_trades": config.min_backtest_trades,
            "minimum_positive_folds": config.min_positive_folds,
            "minimum_active_folds": config.min_active_folds,
            "maximum_drawdown_pct": (
                config.max_drawdown_limit * 100
            ),
            "minimum_expectancy": config.min_expectancy,
            "require_positive_total_return": False,
        },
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
            "approved": False,
            "opportunity_detected": False,
            "opportunity_reason": "candles_insuficientes",
        }

    signals = generate_strategy_signals(data)
    diagnostics = _signal_diagnostics(signals)

    current_opportunities = [
        name
        for name, values in signals.items()
        if values[-1] > 0
    ]

    current_exits = [
        name
        for name, values in signals.items()
        if values[-1] < 0
    ]

    evaluation = evaluate_strategies(
        data,
        config,
    )

    # A oportunidade é informativa.
    # Ela NÃO contorna a validação histórica.
    if not evaluation["approved"]:
        return {
            "engine_version": ENGINE_VERSION,
            "decision": "NEUTRO",
            "reason": evaluation["reason"],
            "regime": regime,
            "strategy": None,
            "confidence": 0.0,
            "approved": False,
            "opportunity_detected": bool(current_opportunities),
            "opportunity_strategies": current_opportunities,
            "exit_signal_strategies": current_exits,
            "opportunity_reason": (
                "sinal_detectado_mas_estrategia_nao_aprovada"
                if current_opportunities
                else "nenhum_novo_sinal_de_entrada"
            ),
            "signal_diagnostics": diagnostics,
            "evaluation": evaluation,
        }

    best = evaluation["best_strategy"]
    latest = signals[best][-1]

    decision = (
        "COMPRA"
        if latest > 0
        else (
            "VENDA"
            if latest < 0
            else "NEUTRO"
        )
    )

    result = evaluation["strategies"][best]

    # Indicador histórico, não probabilidade estatística calibrada.
    confidence = min(
        0.95,
        max(0.0, result["expectancy"] * 10),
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
        "strategy": best,
        "confidence": round(confidence, 4),
        "approved": True,
        "opportunity_detected": bool(current_opportunities),
        "opportunity_strategies": current_opportunities,
        "exit_signal_strategies": current_exits,
        "opportunity_reason": (
            "sinal_detectado"
            if current_opportunities
            else "nenhum_novo_sinal_de_entrada"
        ),
        "signal_diagnostics": diagnostics,
        "evaluation": evaluation,
    }
