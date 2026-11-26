"""Shared SQLite storage and validation for MT4 market-data snapshots."""

from __future__ import annotations

import json
import math
import os
import sqlite3
import statistics
import time
from typing import Any

TIMEFRAMES = ("M5", "M15", "H1")
MAX_SYMBOLS_PER_BATCH = 80
MAX_CANDLES_PER_TIMEFRAME = 120
MAX_SPREAD_HISTORY_SECONDS = 90 * 24 * 60 * 60
SPREAD_SAMPLE_INTERVAL_SECONDS = 300
SPREAD_PIP_SAMPLES = 100


class MarketDataError(ValueError):
    """Raised when a submitted quote or candle batch is malformed."""


def normalize_pair(value: Any) -> str:
    """Extract a six-letter FX pair key from common broker suffixes."""
    if not isinstance(value, str):
        return ""
    candidate = value.strip().upper()
    if len(candidate) < 6:
        return ""
    pair = candidate[:6]
    return pair if all("A" <= character <= "Z" for character in pair) else ""


def pip_size(symbol: str) -> float:
    """Return conventional FX pip size for a six-letter currency pair."""
    pair = normalize_pair(symbol)
    return 0.01 if pair.endswith("JPY") else 0.0001


def _finite_number(value: Any, name: str, *, minimum: float | None = None) -> float:
    if isinstance(value, bool):
        raise MarketDataError(f"{name} must be numeric")
    try:
        result = float(value)
    except (TypeError, ValueError) as exc:
        raise MarketDataError(f"{name} must be numeric") from exc
    if not math.isfinite(result):
        raise MarketDataError(f"{name} must be finite")
    if minimum is not None and result < minimum:
        raise MarketDataError(f"{name} must be at least {minimum}")
    return result


def _validate_candle(value: Any, name: str) -> dict[str, float]:
    if not isinstance(value, dict):
        raise MarketDataError(f"{name} must be an object")
    candle = {
        "time": _finite_number(value.get("time"), f"{name}.time", minimum=1),
        "open": _finite_number(value.get("open"), f"{name}.open", minimum=1e-12),
        "high": _finite_number(value.get("high"), f"{name}.high", minimum=1e-12),
        "low": _finite_number(value.get("low"), f"{name}.low", minimum=1e-12),
        "close": _finite_number(value.get("close"), f"{name}.close", minimum=1e-12),
    }
    if candle["high"] < max(candle["open"], candle["close"], candle["low"]):
        raise MarketDataError(f"{name}.high is below another OHLC value")
    if candle["low"] > min(candle["open"], candle["close"], candle["high"]):
        raise MarketDataError(f"{name}.low is above another OHLC value")
    return candle


def validate_market_batch(payload: Any) -> tuple[float, list[dict[str, Any]]]:
    """Validate a complete sender batch before opening a database transaction."""
    if not isinstance(payload, dict):
        raise MarketDataError("Request body must be a JSON object")
    sent_at = _finite_number(payload.get("sent_at_utc"), "sent_at_utc", minimum=1)
    rows = payload.get("symbols")
    if not isinstance(rows, list) or not rows:
        raise MarketDataError("symbols must be a non-empty array")
    if len(rows) > MAX_SYMBOLS_PER_BATCH:
        raise MarketDataError(f"symbols cannot exceed {MAX_SYMBOLS_PER_BATCH} items")

    validated: list[dict[str, Any]] = []
    seen: set[str] = set()
    for index, item in enumerate(rows):
        name = f"symbols[{index}]"
        if not isinstance(item, dict):
            raise MarketDataError(f"{name} must be an object")
        symbol = normalize_pair(item.get("symbol"))
        if not symbol:
            raise MarketDataError(f"{name}.symbol must contain an FX pair")
        if symbol in seen:
            raise MarketDataError(f"duplicate symbol in batch: {symbol}")
        seen.add(symbol)

        broker_symbol = item.get("broker_symbol", item.get("symbol"))
        if not isinstance(broker_symbol, str) or not broker_symbol.strip():
            raise MarketDataError(f"{name}.broker_symbol must be a string")
        bid = _finite_number(item.get("bid"), f"{name}.bid", minimum=1e-12)
        ask = _finite_number(item.get("ask"), f"{name}.ask", minimum=1e-12)
        if ask < bid:
            raise MarketDataError(f"{name}.ask cannot be less than bid")
        quote_age = _finite_number(
            item.get("quote_age_seconds"), f"{name}.quote_age_seconds"
        )
        broker_time = _finite_number(
            item.get("broker_time"), f"{name}.broker_time", minimum=0
        )

        current_bars: dict[str, dict[str, float]] = {}
        raw_current = item.get("current_bars")
        if not isinstance(raw_current, dict):
            raise MarketDataError(f"{name}.current_bars must be an object")
        for timeframe in TIMEFRAMES:
            current_bars[timeframe] = _validate_candle(
                raw_current.get(timeframe), f"{name}.current_bars.{timeframe}"
            )

        history: dict[str, list[dict[str, float]]] = {}
        raw_history = item.get("history", {})
        if not isinstance(raw_history, dict):
            raise MarketDataError(f"{name}.history must be an object")
        for timeframe in TIMEFRAMES:
            raw_candles = raw_history.get(timeframe, [])
            if not isinstance(raw_candles, list):
                raise MarketDataError(f"{name}.history.{timeframe} must be an array")
            if len(raw_candles) > MAX_CANDLES_PER_TIMEFRAME:
                raise MarketDataError(
                    f"{name}.history.{timeframe} exceeds "
                    f"{MAX_CANDLES_PER_TIMEFRAME} candles"
                )
            history[timeframe] = [
                _validate_candle(candle, f"{name}.history.{timeframe}[{candle_index}]")
                for candle_index, candle in enumerate(raw_candles)
            ]

        validated.append(
            {
                "symbol": symbol,
                "broker_symbol": broker_symbol.strip(),
                "bid": bid,
                "ask": ask,
                "quote_age_seconds": quote_age,
                "broker_time": broker_time,
                "current_bars": current_bars,
                "history": history,
            }
        )
    return sent_at, validated


def _connect(db_path: str | os.PathLike[str]) -> sqlite3.Connection:
    absolute_path = os.path.abspath(os.fspath(db_path))
    os.makedirs(os.path.dirname(absolute_path), exist_ok=True)
    connection = sqlite3.connect(absolute_path, timeout=10)
    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA busy_timeout = 10000")
    return connection


def initialize_market_data_db(db_path: str | os.PathLike[str]) -> None:
    connection = _connect(db_path)
    try:
        connection.executescript(
            """
            CREATE TABLE IF NOT EXISTS market_quotes (
                symbol TEXT PRIMARY KEY,
                broker_symbol TEXT NOT NULL,
                bid REAL NOT NULL,
                ask REAL NOT NULL,
                quote_age_seconds REAL NOT NULL,
                broker_time REAL NOT NULL,
                sent_at_utc REAL NOT NULL,
                received_at REAL NOT NULL,
                current_bars_json TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS market_candles (
                symbol TEXT NOT NULL,
                timeframe TEXT NOT NULL,
                bar_time REAL NOT NULL,
                open REAL NOT NULL,
                high REAL NOT NULL,
                low REAL NOT NULL,
                close REAL NOT NULL,
                received_at REAL NOT NULL,
                PRIMARY KEY (symbol, timeframe, bar_time)
            );
            CREATE INDEX IF NOT EXISTS idx_market_candles_lookup
                ON market_candles(symbol, timeframe, bar_time DESC);
            CREATE TABLE IF NOT EXISTS market_spread_samples (
                sample_id INTEGER PRIMARY KEY AUTOINCREMENT,
                symbol TEXT NOT NULL,
                spread_pips REAL NOT NULL,
                received_at REAL NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_market_spread_lookup
                ON market_spread_samples(symbol, sample_id DESC);
            CREATE INDEX IF NOT EXISTS idx_market_spread_age
                ON market_spread_samples(received_at);
            """
        )
        connection.commit()
    finally:
        connection.close()


def store_market_batch(
    db_path: str | os.PathLike[str],
    sent_at: float,
    symbols: list[dict[str, Any]],
    *,
    received_at: float | None = None,
) -> int:
    """Atomically update shared quotes, candle history, and spread samples."""
    now = time.time() if received_at is None else float(received_at)
    connection = _connect(db_path)
    try:
        connection.execute("BEGIN IMMEDIATE")
        for item in symbols:
            symbol = item["symbol"]
            connection.execute(
                """
                INSERT INTO market_quotes
                    (symbol, broker_symbol, bid, ask, quote_age_seconds,
                     broker_time, sent_at_utc, received_at, current_bars_json)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(symbol) DO UPDATE SET
                    broker_symbol = excluded.broker_symbol,
                    bid = excluded.bid,
                    ask = excluded.ask,
                    quote_age_seconds = excluded.quote_age_seconds,
                    broker_time = excluded.broker_time,
                    sent_at_utc = excluded.sent_at_utc,
                    received_at = excluded.received_at,
                    current_bars_json = excluded.current_bars_json
                """,
                (
                    symbol,
                    item["broker_symbol"],
                    item["bid"],
                    item["ask"],
                    item["quote_age_seconds"],
                    item["broker_time"],
                    sent_at,
                    now,
                    json.dumps(item["current_bars"], separators=(",", ":")),
                ),
            )
            spread = (item["ask"] - item["bid"]) / pip_size(symbol)
            last_sample = connection.execute(
                """
                SELECT received_at FROM market_spread_samples
                WHERE symbol = ? ORDER BY sample_id DESC LIMIT 1
                """,
                (symbol,),
            ).fetchone()
            if (
                last_sample is None
                or now - float(last_sample["received_at"]) >= SPREAD_SAMPLE_INTERVAL_SECONDS
            ):
                connection.execute(
                    """
                    INSERT INTO market_spread_samples (symbol, spread_pips, received_at)
                    VALUES (?, ?, ?)
                    """,
                    (symbol, spread, now),
                )
            for timeframe in TIMEFRAMES:
                for candle in item["history"].get(timeframe, []):
                    connection.execute(
                        """
                        INSERT INTO market_candles
                            (symbol, timeframe, bar_time, open, high, low, close, received_at)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                        ON CONFLICT(symbol, timeframe, bar_time) DO UPDATE SET
                            open = excluded.open,
                            high = excluded.high,
                            low = excluded.low,
                            close = excluded.close,
                            received_at = excluded.received_at
                        """,
                        (
                            symbol,
                            timeframe,
                            candle["time"],
                            candle["open"],
                            candle["high"],
                            candle["low"],
                            candle["close"],
                            now,
                        ),
                    )

        connection.execute(
            "DELETE FROM market_spread_samples WHERE received_at < ?",
            (now - MAX_SPREAD_HISTORY_SECONDS,),
        )
        connection.execute(
            "DELETE FROM market_candles WHERE bar_time < ?",
            (now - MAX_SPREAD_HISTORY_SECONDS,),
        )
        connection.commit()
        return len(symbols)
    except Exception:
        connection.rollback()
        raise
    finally:
        connection.close()


def load_market_snapshot(
    db_path: str | os.PathLike[str],
    symbol: str,
    *,
    now: float | None = None,
    candle_limit: int = 100,
    spread_limit: int = SPREAD_PIP_SAMPLES + 1,
) -> dict[str, Any] | None:
    pair = normalize_pair(symbol)
    if not pair:
        return None
    current_time = time.time() if now is None else float(now)
    connection = _connect(db_path)
    try:
        quote = connection.execute(
            "SELECT * FROM market_quotes WHERE symbol = ?", (pair,)
        ).fetchone()
        if quote is None:
            return None
        received_at = float(quote["received_at"])
        candles: dict[str, list[dict[str, float]]] = {}
        for timeframe in TIMEFRAMES:
            rows = connection.execute(
                """
                SELECT bar_time, open, high, low, close
                FROM market_candles
                WHERE symbol = ? AND timeframe = ?
                ORDER BY bar_time DESC
                LIMIT ?
                """,
                (pair, timeframe, candle_limit),
            ).fetchall()
            candles[timeframe] = [
                {
                    "time": float(row["bar_time"]),
                    "open": float(row["open"]),
                    "high": float(row["high"]),
                    "low": float(row["low"]),
                    "close": float(row["close"]),
                }
                for row in reversed(rows)
            ]
        samples = connection.execute(
            """
            SELECT spread_pips
            FROM market_spread_samples
            WHERE symbol = ? AND received_at < ?
            ORDER BY sample_id DESC
            LIMIT ?
            """,
            (pair, received_at, spread_limit),
        ).fetchall()
    finally:
        connection.close()

    return {
        "symbol": pair,
        "broker_symbol": str(quote["broker_symbol"]),
        "bid": float(quote["bid"]),
        "ask": float(quote["ask"]),
        "quote_age_seconds": float(quote["quote_age_seconds"]),
        "broker_time": float(quote["broker_time"]),
        "sent_at_utc": float(quote["sent_at_utc"]),
        "received_at": received_at,
        "ingest_age_seconds": max(0.0, current_time - received_at),
        "current_bars": json.loads(quote["current_bars_json"]),
        "candles": candles,
        # Put the latest quote first. The engine excludes it and compares it
        # only with stored samples from earlier snapshots.
        "spread_samples": [
            (float(quote["ask"]) - float(quote["bid"])) / pip_size(pair),
            *[float(row["spread_pips"]) for row in samples],
        ],
    }


def get_market_data_summary(
    db_path: str | os.PathLike[str],
    *,
    now: float | None = None,
) -> dict[str, Any]:
    current_time = time.time() if now is None else float(now)
    connection = _connect(db_path)
    try:
        rows = connection.execute(
            """
            SELECT q.symbol, q.broker_symbol, q.bid, q.ask, q.received_at,
                   q.quote_age_seconds,
                   (SELECT COUNT(*) FROM market_candles c
                    WHERE c.symbol = q.symbol AND c.timeframe = 'M5') AS m5_count,
                   (SELECT COUNT(*) FROM market_candles c
                    WHERE c.symbol = q.symbol AND c.timeframe = 'M15') AS m15_count,
                   (SELECT COUNT(*) FROM market_candles c
                    WHERE c.symbol = q.symbol AND c.timeframe = 'H1') AS h1_count,
                   (SELECT COUNT(*) FROM market_spread_samples s
                    WHERE s.symbol = q.symbol) AS spread_count
            FROM market_quotes q
            ORDER BY q.symbol
            """
        ).fetchall()
        spread_rows: dict[str, list[sqlite3.Row]] = {}
        for row in rows:
            spread_rows[str(row["symbol"])] = connection.execute(
                """
                SELECT spread_pips, received_at
                FROM market_spread_samples
                WHERE symbol = ?
                ORDER BY sample_id DESC
                LIMIT ?
                """,
                (row["symbol"], SPREAD_PIP_SAMPLES),
            ).fetchall()
    finally:
        connection.close()

    return {
        "symbol_count": len(rows),
        "symbols": [
            {
                "symbol": str(row["symbol"]),
                "broker_symbol": str(row["broker_symbol"]),
                "received_age_seconds": max(0.0, current_time - float(row["received_at"])),
                "quote_age_seconds": float(row["quote_age_seconds"]),
                "history_counts": {
                    "M5": int(row["m5_count"]),
                    "M15": int(row["m15_count"]),
                    "H1": int(row["h1_count"]),
                },
                "spread_samples": int(row["spread_count"]),
                "spread_summary": _spread_summary(
                    row,
                    spread_rows[str(row["symbol"])],
                    current_time,
                ),
            }
            for row in rows
        ],
    }


def _spread_summary(
    quote: sqlite3.Row,
    samples: list[sqlite3.Row],
    current_time: float,
) -> dict[str, float | int | None]:
    symbol = str(quote["symbol"])
    values = sorted(float(row["spread_pips"]) for row in samples)
    if values:
        p95_index = min(len(values) - 1, math.ceil(0.95 * len(values)) - 1)
        latest_sample_age = max(0.0, current_time - float(samples[0]["received_at"]))
        median = statistics.median(values)
        average = statistics.mean(values)
        p95 = values[p95_index]
        maximum = values[-1]
    else:
        latest_sample_age = None
        median = average = p95 = maximum = None

    current = (
        (float(quote["ask"]) - float(quote["bid"])) / pip_size(symbol)
    )
    return {
        "current_pips": current,
        "median_pips": median,
        "average_pips": average,
        "p95_pips": p95,
        "maximum_pips": maximum,
        "recent_samples": len(values),
        "latest_sample_age_seconds": latest_sample_age,
    }
