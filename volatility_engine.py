"""Pure-Python volatility and execution-quality checks for MATIC signals."""

from __future__ import annotations

import math
import statistics
from typing import Any


DEFAULT_THRESHOLDS = {
    "atr_period": 14,
    "atr_baseline_periods": 20,
    "h1_range_low_ratio": 0.70,
    "atr_low_ratio": 0.75,
    "velocity_low_ratio": 0.35,
    "h1_active_ratio": 1.25,
    "high_volatility_ratio": 1.50,
    "strong_volatility_ratio": 2.00,
    "max_relative_spread": 2.00,
    "minimum_spread_samples": 10,
    "minimum_h1_candles": 63,
    "minimum_m15_candles": 35,
    "minimum_m5_candles": 35,
}


def _number(value: Any) -> float | None:
    if isinstance(value, bool):
        return None
    try:
        result = float(value)
    except (TypeError, ValueError):
        return None
    return result if math.isfinite(result) else None


def _median(values: list[float]) -> float | None:
    clean = [value for value in values if math.isfinite(value) and value > 0]
    return statistics.median(clean) if clean else None


def _true_ranges(candles: list[dict[str, Any]]) -> list[float]:
    result: list[float] = []
    previous_close: float | None = None
    for candle in candles:
        high = _number(candle.get("high"))
        low = _number(candle.get("low"))
        close = _number(candle.get("close"))
        if high is None or low is None or close is None or high < low:
            return []
        if previous_close is None:
            tr = high - low
        else:
            tr = max(high - low, abs(high - previous_close), abs(low - previous_close))
        result.append(tr)
        previous_close = close
    return result


def _atr_values(candles: list[dict[str, Any]], period: int) -> list[float]:
    true_ranges = _true_ranges(candles)
    if len(true_ranges) < period:
        return []
    return [
        sum(true_ranges[index - period + 1 : index + 1]) / period
        for index in range(period - 1, len(true_ranges))
    ]


def _ratio(numerator: float | None, denominator: float | None) -> float | None:
    if numerator is None or denominator is None or denominator <= 0:
        return None
    return numerator / denominator


def _volatility_measurements(
    snapshot: dict[str, Any], thresholds: dict[str, Any]
) -> tuple[dict[str, Any] | None, str | None]:
    candles = snapshot.get("candles")
    current_bars = snapshot.get("current_bars")
    if not isinstance(candles, dict) or not isinstance(current_bars, dict):
        return None, "Market data is missing candle history."

    periods = int(thresholds["atr_period"])
    baseline_count = int(thresholds["atr_baseline_periods"])
    required = {
        "H1": max(int(thresholds["minimum_h1_candles"]), periods + baseline_count + 1),
        "M15": max(int(thresholds["minimum_m15_candles"]), periods + baseline_count + 1),
        "M5": max(int(thresholds["minimum_m5_candles"]), periods + baseline_count + 1),
    }
    for timeframe, minimum in required.items():
        series = candles.get(timeframe)
        if not isinstance(series, list) or len(series) < minimum:
            return None, (
                f"Insufficient {timeframe} history: need {minimum} completed candles."
            )

    h1 = candles["H1"]
    h1_ranges = [
        float(bar["high"]) - float(bar["low"])
        for bar in h1
        if _number(bar.get("high")) is not None
        and _number(bar.get("low")) is not None
        and float(bar["high"]) >= float(bar["low"])
    ]
    if len(h1_ranges) < 48:
        return None, "Insufficient completed H1 candles for the 48-bar range baseline."

    current_h1 = current_bars.get("H1")
    if not isinstance(current_h1, dict):
        return None, "Developing H1 candle is missing."
    current_h1_range = _number(current_h1.get("high"))
    current_h1_low = _number(current_h1.get("low"))
    if (
        current_h1_range is None
        or current_h1_low is None
        or current_h1_range < current_h1_low
    ):
        return None, "Developing H1 candle has invalid OHLC values."
    current_h1_range -= current_h1_low

    range20 = _median(h1_ranges[-20:])
    range48 = _median(h1_ranges[-48:])
    mean_range20 = statistics.mean(h1_ranges[-20:])
    mean_range48 = statistics.mean(h1_ranges[-48:])
    h1_range_ratio20 = _ratio(current_h1_range, range20)
    h1_range_ratio48 = _ratio(current_h1_range, range48)
    h1_mean_range_ratio20 = _ratio(current_h1_range, mean_range20)
    h1_mean_range_ratio48 = _ratio(current_h1_range, mean_range48)

    atr_metrics: dict[str, dict[str, float | None]] = {}
    for timeframe in ("H1", "M15", "M5"):
        atrs = _atr_values(candles[timeframe], periods)
        if len(atrs) < baseline_count + 1:
            return None, f"Insufficient {timeframe} ATR history."
        baseline = _median(atrs[-(baseline_count + 1) : -1])
        atr_metrics[timeframe] = {
            "current": atrs[-1],
            "baseline": baseline,
            "ratio": _ratio(atrs[-1], baseline),
        }
        if atr_metrics[timeframe]["ratio"] is None:
            return None, f"Unable to calculate {timeframe} ATR ratio."

    bid = _number(snapshot.get("bid"))
    ask = _number(snapshot.get("ask"))
    if bid is None or ask is None or bid <= 0 or ask < bid:
        return None, "Bid or ask is invalid."
    mid = (bid + ask) / 2

    velocity_metrics: dict[str, float | None] = {}
    for timeframe in ("M5", "M15"):
        series = candles[timeframe]
        reference_close = _number(series[-1].get("close")) if series else None
        atr = atr_metrics[timeframe]["current"]
        velocity_metrics[timeframe] = (
            abs(mid - reference_close) / float(atr)
            if reference_close is not None and atr and float(atr) > 0
            else None
        )
        if velocity_metrics[timeframe] is None:
            return None, f"Unable to calculate {timeframe} price velocity."

    metrics: dict[str, Any] = {
        "h1_current_range": current_h1_range,
        "h1_median_range_20": range20,
        "h1_median_range_48": range48,
        "h1_average_range_20": mean_range20,
        "h1_average_range_48": mean_range48,
        "h1_range_ratio_20": h1_range_ratio20,
        "h1_range_ratio_48": h1_range_ratio48,
        "h1_average_range_ratio_20": h1_mean_range_ratio20,
        "h1_average_range_ratio_48": h1_mean_range_ratio48,
        "atr": atr_metrics,
        "velocity_atr_ratio": velocity_metrics,
        "history_counts": {key: len(candles[key]) for key in ("M5", "M15", "H1")},
    }
    if any(
        value is None
        for value in (
            h1_range_ratio20,
            h1_range_ratio48,
            h1_mean_range_ratio20,
            h1_mean_range_ratio48,
        )
    ):
        return None, "Unable to calculate H1 range ratios."
    return metrics, None


def evaluate_market(
    snapshot: dict[str, Any] | None,
    *,
    symbol: str,
    thresholds: dict[str, Any] | None = None,
    max_age_seconds: float = 30.0,
    max_quote_age_seconds: float = 120.0,
    absolute_max_spread_pips: float | None = None,
) -> dict[str, Any]:
    """Return an auditable pass/block decision without side effects."""
    config = dict(DEFAULT_THRESHOLDS)
    if thresholds:
        config.update(thresholds)
    if snapshot is None:
        return {
            "allowed": False,
            "classification": "unavailable",
            "reasons": ["No market-data snapshot is available."],
            "metrics": {},
        }

    ingest_age = _number(snapshot.get("ingest_age_seconds"))
    quote_age = _number(snapshot.get("quote_age_seconds"))
    if ingest_age is None or ingest_age > max_age_seconds:
        return {
            "allowed": False,
            "classification": "stale",
            "reasons": [f"Market-data snapshot is stale (limit {max_age_seconds:g}s)."],
            "metrics": {"ingest_age_seconds": ingest_age},
        }
    if quote_age is None or quote_age < 0 or quote_age > max_quote_age_seconds:
        return {
            "allowed": False,
            "classification": "stale",
            "reasons": [
                f"Broker quote is stale or invalid (limit {max_quote_age_seconds:g}s)."
            ],
            "metrics": {"quote_age_seconds": quote_age},
        }

    bid = _number(snapshot.get("bid"))
    ask = _number(snapshot.get("ask"))
    if bid is None or ask is None or bid <= 0 or ask < bid:
        return {
            "allowed": False,
            "classification": "invalid_data",
            "reasons": ["Bid or ask is invalid."],
            "metrics": {"bid": bid, "ask": ask},
        }

    pip = 0.01 if symbol.upper().endswith("JPY") else 0.0001
    spread_pips = (ask - bid) / pip
    spread_samples = snapshot.get("spread_samples")
    if not isinstance(spread_samples, list):
        spread_samples = []
    # The latest sample is the current quote. Exclude it from its own baseline.
    baseline_samples = [
        value for value in spread_samples[1:] if _number(value) is not None and float(value) > 0
    ]
    minimum_samples = int(config["minimum_spread_samples"])
    if len(baseline_samples) < minimum_samples:
        return {
            "allowed": False,
            "classification": "insufficient_spread_history",
            "reasons": [
                f"Need {minimum_samples} prior spread samples; "
                f"have {len(baseline_samples)}."
            ],
            "metrics": {"spread_pips": spread_pips, "spread_samples": len(baseline_samples)},
        }
    numeric_spreads = [float(value) for value in baseline_samples]
    normal_spread = _median(numeric_spreads)
    average_spread = statistics.mean(numeric_spreads) if numeric_spreads else None
    relative_spread = _ratio(spread_pips, normal_spread)
    if normal_spread is None or average_spread is None or relative_spread is None:
        return {
            "allowed": False,
            "classification": "invalid_data",
            "reasons": ["Unable to calculate normal spread."],
            "metrics": {"spread_pips": spread_pips},
        }
    if absolute_max_spread_pips is None or absolute_max_spread_pips <= 0:
        return {
            "allowed": False,
            "classification": "spread_limit_unconfigured",
            "reasons": [f"No positive absolute spread limit is configured for {symbol}."],
            "metrics": {
                "spread_pips": spread_pips,
                "normal_spread_pips": normal_spread,
                "average_spread_pips": average_spread,
                "relative_spread_ratio": relative_spread,
            },
        }
    if spread_pips > absolute_max_spread_pips:
        return {
            "allowed": False,
            "classification": "excessive_spread",
            "reasons": [
                f"Spread {spread_pips:.2f} pips exceeds the "
                f"{absolute_max_spread_pips:.2f}-pip symbol limit."
            ],
            "metrics": {
                "spread_pips": spread_pips,
                "absolute_max_spread_pips": absolute_max_spread_pips,
                "normal_spread_pips": normal_spread,
                "average_spread_pips": average_spread,
                "relative_spread_ratio": relative_spread,
            },
        }
    if relative_spread > float(config["max_relative_spread"]):
        return {
            "allowed": False,
            "classification": "excessive_spread",
            "reasons": [
                f"Spread is {relative_spread:.2f}x its recent median "
                f"(limit {float(config['max_relative_spread']):.2f}x)."
            ],
            "metrics": {
                "spread_pips": spread_pips,
                "absolute_max_spread_pips": absolute_max_spread_pips,
                "normal_spread_pips": normal_spread,
                "average_spread_pips": average_spread,
                "relative_spread_ratio": relative_spread,
            },
        }

    metrics, error = _volatility_measurements(snapshot, config)
    if error:
        return {
            "allowed": False,
            "classification": "insufficient_or_invalid_data",
            "reasons": [error],
            "metrics": {
                "spread_pips": spread_pips,
                "normal_spread_pips": normal_spread,
                "relative_spread_ratio": relative_spread,
            },
        }
    assert metrics is not None
    metrics["spread_pips"] = spread_pips
    metrics["absolute_max_spread_pips"] = absolute_max_spread_pips
    metrics["normal_spread_pips"] = normal_spread
    metrics["average_spread_pips"] = average_spread
    metrics["relative_spread_ratio"] = relative_spread
    metrics["spread_elevated"] = relative_spread >= 1.5
    metrics["ingest_age_seconds"] = ingest_age
    metrics["quote_age_seconds"] = quote_age

    atr_ratios = [
        float(metrics["atr"][timeframe]["ratio"])
        for timeframe in ("H1", "M15", "M5")
    ]
    velocity_ratios = [
        float(metrics["velocity_atr_ratio"][timeframe])
        for timeframe in ("M5", "M15")
    ]
    h1_low = (
        float(metrics["h1_range_ratio_20"]) < float(config["h1_range_low_ratio"])
        and float(metrics["h1_range_ratio_48"]) < float(config["h1_range_low_ratio"])
        and float(metrics["h1_average_range_ratio_20"])
        < float(config["h1_range_low_ratio"])
        and float(metrics["h1_average_range_ratio_48"])
        < float(config["h1_range_low_ratio"])
    )
    all_timeframes_contracted = all(
        ratio < float(config["atr_low_ratio"]) for ratio in atr_ratios
    )
    both_velocities_slow = all(
        ratio < float(config["velocity_low_ratio"]) for ratio in velocity_ratios
    )
    is_low = h1_low and all_timeframes_contracted and both_velocities_slow

    all_ratios = [
        float(metrics["h1_range_ratio_20"]),
        float(metrics["h1_range_ratio_48"]),
        float(metrics["h1_average_range_ratio_20"]),
        float(metrics["h1_average_range_ratio_48"]),
        *atr_ratios,
        *velocity_ratios,
    ]
    peak = max(all_ratios)
    if peak >= float(config["strong_volatility_ratio"]):
        classification = "strong"
    elif peak >= float(config["high_volatility_ratio"]):
        classification = "high"
    elif peak >= float(config["h1_active_ratio"]):
        classification = "active"
    elif is_low:
        classification = "low"
    else:
        classification = "normal"

    reasons = (
        ["Market is compressed across H1, M15, and M5."]
        if is_low
        else ["Volatility is active or normal and spread is within limits."]
    )
    if metrics["spread_elevated"] and not is_low:
        reasons.append("Spread is elevated versus its median but remains below block limits.")

    return {
        "allowed": not is_low,
        "classification": classification,
        "reasons": reasons,
        "metrics": metrics,
    }
