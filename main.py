import os
import json
import hmac
import logging
import sqlite3
import time
from datetime import datetime, timedelta
from pathlib import Path

import pytz
import requests
from flask import Flask, request, jsonify
from dotenv import load_dotenv
import market_data
import volatility_engine

load_dotenv()

app = Flask(__name__)
app.config["MAX_CONTENT_LENGTH"] = 8 * 1024 * 1024
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)

WEBHOOK_SECRET = os.getenv("WEBHOOK_SECRET", "")
FORWARD_WEBHOOK_URL = os.getenv("FORWARD_WEBHOOK_URL", "")
STATE_DB_PATH = os.getenv(
    "NEWS_GATE_STATE_DB",
    str(Path(__file__).with_name("news_gate_state.sqlite3")),
)
NY_TZ = pytz.timezone("America/New_York")
UTC_TZ = pytz.utc

FF_FEED_URL = "https://nfs.faireconomy.media/ff_calendar_thisweek.json"
CACHE_TTL_SECONDS = 15 * 60

WINDOW_LEAD_MINUTES = 5
WINDOW_TRAIL_HOURS = 5.5
CURRENCY_BURST_MINUTES = 5
CURRENCY_BURST_SECONDS = CURRENCY_BURST_MINUTES * 60
COOLDOWN_POLICY_VERSION = "currency-burst-5m-v1"

MARKET_DATA_SECRET = os.getenv("MARKET_DATA_SECRET", "")
VOLATILITY_GATE_MODE = os.getenv("VOLATILITY_GATE_MODE", "off").strip().lower()
if VOLATILITY_GATE_MODE not in {"off", "shadow", "enforce"}:
    raise RuntimeError("VOLATILITY_GATE_MODE must be off, shadow, or enforce")


def _positive_env_float(name: str, default: float) -> float:
    try:
        value = float(os.getenv(name, str(default)))
    except ValueError as exc:
        raise RuntimeError(f"{name} must be numeric") from exc
    if value <= 0:
        raise RuntimeError(f"{name} must be greater than zero")
    return value


def _positive_env_int(name: str, default: int) -> int:
    try:
        value = int(os.getenv(name, str(default)))
    except ValueError as exc:
        raise RuntimeError(f"{name} must be an integer") from exc
    if value <= 0:
        raise RuntimeError(f"{name} must be greater than zero")
    return value


def _load_spread_limits() -> dict[str, float]:
    raw = os.getenv("VOL_SPREAD_MAX_PIPS_JSON", "{}")
    try:
        value = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise RuntimeError("VOL_SPREAD_MAX_PIPS_JSON must be valid JSON") from exc
    if not isinstance(value, dict):
        raise RuntimeError("VOL_SPREAD_MAX_PIPS_JSON must be a JSON object")
    limits: dict[str, float] = {}
    for raw_symbol, raw_limit in value.items():
        symbol = market_data.normalize_pair(raw_symbol)
        if not symbol:
            raise RuntimeError(
                f"VOL_SPREAD_MAX_PIPS_JSON contains invalid FX symbol {raw_symbol!r}"
            )
        try:
            limit = float(raw_limit)
        except (TypeError, ValueError) as exc:
            raise RuntimeError(
                f"Spread limit for {raw_symbol} must be numeric"
            ) from exc
        if limit <= 0:
            raise RuntimeError(f"Spread limit for {raw_symbol} must be greater than zero")
        limits[symbol] = limit
    return limits


VOL_MARKET_DATA_MAX_AGE_SECONDS = _positive_env_float(
    "VOL_MARKET_DATA_MAX_AGE_SECONDS", 30
)
VOL_MAX_QUOTE_AGE_SECONDS = _positive_env_float("VOL_MAX_QUOTE_AGE_SECONDS", 120)
VOL_SPREAD_MAX_PIPS = _load_spread_limits()
VOL_THRESHOLDS = dict(volatility_engine.DEFAULT_THRESHOLDS)
for _threshold_key, _env_name, _cast in (
    ("atr_period", "VOL_ATR_PERIOD", int),
    ("atr_baseline_periods", "VOL_ATR_BASELINE_PERIODS", int),
    ("h1_range_low_ratio", "VOL_H1_RANGE_LOW_RATIO", float),
    ("atr_low_ratio", "VOL_ATR_LOW_RATIO", float),
    ("velocity_low_ratio", "VOL_VELOCITY_LOW_RATIO", float),
    ("h1_active_ratio", "VOL_ACTIVE_RATIO", float),
    ("high_volatility_ratio", "VOL_HIGH_RATIO", float),
    ("strong_volatility_ratio", "VOL_STRONG_RATIO", float),
    ("max_relative_spread", "VOL_SPREAD_RELATIVE_MAX", float),
    ("minimum_spread_samples", "VOL_MIN_SPREAD_SAMPLES", int),
    ("minimum_h1_candles", "VOL_MIN_H1_CANDLES", int),
    ("minimum_m15_candles", "VOL_MIN_M15_CANDLES", int),
    ("minimum_m5_candles", "VOL_MIN_M5_CANDLES", int),
):
    try:
        _value = _cast(os.getenv(_env_name, str(VOL_THRESHOLDS[_threshold_key])))
    except ValueError as exc:
        raise RuntimeError(f"{_env_name} has an invalid value") from exc
    if _value <= 0:
        raise RuntimeError(f"{_env_name} must be greater than zero")
    VOL_THRESHOLDS[_threshold_key] = _value

VOLATILITY_ONLY_CLASSIFICATIONS = {"active", "high", "strong"}

ENABLE_CORRELATED_NEWS = True

CORRELATED_NEWS_UNLOCKS = {
    "USD": [
        "EURJPY",
        "GBPJPY",
        "AUDJPY",
        "NZDJPY",
        "CADJPY",
        "CHFJPY",
        "AUDCAD",
        "NZDCAD",
    ],
    "EUR": [
        "GBPUSD",
    ],
    "GBP": [
        "EURUSD",
    ],
    "JPY": [
    ],
    "AUD": [
        "NZDUSD",
        "NZDJPY",
        "NZDCAD",
    ],
    "NZD": [
        "AUDUSD",
        "AUDJPY",
        "AUDCAD",
    ],
    "CAD": [
        "AUDUSD",
        "NZDUSD",
        "AUDJPY",
        "NZDJPY",
    ],
    "CHF": [
    ],
}

_cache_events: list[tuple[str, datetime]] = []
_cache_fetched_at: datetime | None = None
_cache_status: str = "empty"


def _fetch_ff_calendar() -> tuple[list[tuple[str, datetime]], str]:
    try:
        resp = requests.get(FF_FEED_URL, timeout=10,
                            headers={"User-Agent": "MATIC-News-Gate/1.0"})
        resp.raise_for_status()
        data = resp.json()
    except Exception as exc:
        log.error("Failed to fetch Forex Factory feed: %s", exc)
        return [], f"fetch_error: {exc}"

    events: list[tuple[str, datetime]] = []
    for item in data:
        if str(item.get("impact", "")).strip().lower() not in ("high", "medium"):
            continue
        currency = str(item.get("country", "")).strip().upper()
        if not currency:
            continue
        date_str = item.get("date", "")
        try:
            dt_utc = datetime.fromisoformat(date_str)
            if dt_utc.tzinfo is None:
                dt_utc = UTC_TZ.localize(dt_utc)
            dt_ny = dt_utc.astimezone(NY_TZ)
        except Exception as exc:
            log.warning("Could not parse date %r: %s", date_str, exc)
            continue
        events.append((currency, dt_ny))

    log.info("Forex Factory feed loaded: %d high/medium-impact events this week", len(events))
    return events, "ok"


def get_news_events() -> list[tuple[str, datetime]]:
    global _cache_events, _cache_fetched_at, _cache_status

    now = datetime.now(UTC_TZ)
    cache_age = (now - _cache_fetched_at).total_seconds() if _cache_fetched_at else None

    if _cache_fetched_at is None or cache_age > CACHE_TTL_SECONDS:
        events, status = _fetch_ff_calendar()
        if status == "ok":
            _cache_events = events
            _cache_fetched_at = now
            _cache_status = "live"
        else:
            if _cache_fetched_at is not None:
                age_min = int(cache_age // 60)
                _cache_status = f"stale_cache ({age_min}m old)"
                log.warning("Using stale FF cache (%dm old) — feed unreachable", age_min)
            else:
                _cache_status = "feed_unreachable"
                log.error("FF feed unreachable and no cache available — blocking all alerts")
                return []

    return _cache_events


def normalize_symbol(symbol: str) -> str:
    symbol = symbol.strip().upper()
    for suffix in (".PRO", ".FX", "=X", "_SB", "_OTC"):
        if symbol.endswith(suffix):
            symbol = symbol[: -len(suffix)]
    return symbol


def parse_symbol(symbol: str) -> tuple[str, str] | None:
    symbol = normalize_symbol(symbol)
    if len(symbol) == 6 and symbol.isalpha():
        return symbol[:3], symbol[3:]
    return None


def _connect_state_db() -> sqlite3.Connection:
    """Open the shared SQLite store used for cross-worker currency bursts."""
    db_path = os.path.abspath(STATE_DB_PATH)
    os.makedirs(os.path.dirname(db_path), exist_ok=True)
    connection = sqlite3.connect(db_path, timeout=10)
    connection.execute("PRAGMA busy_timeout = 10000")
    return connection


def initialize_state_db() -> None:
    """Create state tables and clear locks left by an older cooldown policy."""
    connection = _connect_state_db()
    try:
        connection.execute("BEGIN IMMEDIATE")
        connection.execute(
            """
            CREATE TABLE IF NOT EXISTS currency_cooldowns (
                currency TEXT PRIMARY KEY,
                locked_until REAL NOT NULL,
                source_symbol TEXT NOT NULL
            )
            """
        )
        connection.execute(
            """
            CREATE TABLE IF NOT EXISTS state_metadata (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            )
            """
        )
        row = connection.execute(
            "SELECT value FROM state_metadata WHERE key = ?",
            ("currency_lock_policy",),
        ).fetchone()

        if row is None or row[0] != COOLDOWN_POLICY_VERSION:
            connection.execute("DELETE FROM currency_cooldowns")
            connection.execute(
                """
                INSERT INTO state_metadata (key, value)
                VALUES (?, ?)
                ON CONFLICT(key) DO UPDATE SET value = excluded.value
                """,
                ("currency_lock_policy", COOLDOWN_POLICY_VERSION),
            )
            log.info(
                "Currency lock state reset for policy %s",
                COOLDOWN_POLICY_VERSION,
            )
        connection.commit()
    except Exception:
        connection.rollback()
        raise
    finally:
        connection.close()


def get_active_currency_cooldowns(
    now_epoch: float | None = None,
) -> dict[str, dict[str, float | str]]:
    """Return active currency locks shared by all Gunicorn workers."""
    now = time.time() if now_epoch is None else now_epoch
    with _connect_state_db() as connection:
        rows = connection.execute(
            """
            SELECT currency, locked_until, source_symbol
            FROM currency_cooldowns
            WHERE locked_until > ?
            """,
            (now,),
        ).fetchall()

    return {
        currency: {
            "locked_until": locked_until,
            "source_symbol": source_symbol,
        }
        for currency, locked_until, source_symbol in rows
    }


def get_symbol_cooldown_reason(
    symbol: str,
    now_epoch: float | None = None,
) -> str | None:
    """Explain whether either currency in a pair is reserved for this burst."""
    currencies = parse_symbol(symbol)
    if currencies is None:
        return None

    now = time.time() if now_epoch is None else now_epoch
    active = get_active_currency_cooldowns(now)
    conflicts = []
    for currency in currencies:
        lock = active.get(currency)
        if lock:
            remaining = _format_remaining_time(lock["locked_until"], now)
            conflicts.append(
                f"{currency} is reserved by {lock['source_symbol']} "
                f"for about {remaining}"
            )

    if not conflicts:
        return None
    return "Currency burst limit active: " + "; ".join(conflicts) + "."


def _format_remaining_time(locked_until: float | str, now: float) -> str:
    remaining_seconds = max(1, int(float(locked_until) - now))
    if remaining_seconds < 60:
        return f"{remaining_seconds} more second(s)"
    remaining_minutes = (remaining_seconds + 59) // 60
    return f"{remaining_minutes} more minute(s)"


def reserve_symbol_currencies(
    symbol: str,
    now_epoch: float | None = None,
) -> tuple[bool, str, float | None]:
    """Atomically reserve both currencies for five minutes across workers."""
    currencies = parse_symbol(symbol)
    if currencies is None:
        return False, f"Cannot parse symbol '{symbol}'", None

    now = time.time() if now_epoch is None else now_epoch
    locked_until = now + CURRENCY_BURST_SECONDS
    connection = _connect_state_db()
    try:
        connection.execute("BEGIN IMMEDIATE")
        connection.execute(
            "DELETE FROM currency_cooldowns WHERE locked_until <= ?",
            (now,),
        )
        rows = connection.execute(
            """
            SELECT currency, locked_until, source_symbol
            FROM currency_cooldowns
            WHERE currency IN (?, ?) AND locked_until > ?
            """,
            (*currencies, now),
        ).fetchall()

        if rows:
            connection.rollback()
            conflicts = []
            for currency, expiry, source_symbol in rows:
                remaining = _format_remaining_time(expiry, now)
                conflicts.append(
                    f"{currency} is reserved by {source_symbol} "
                    f"for about {remaining}"
                )
            return (
                False,
                "Currency burst limit active: " + "; ".join(conflicts) + ".",
                None,
            )

        clean_symbol = normalize_symbol(symbol)
        connection.executemany(
            """
            INSERT INTO currency_cooldowns (currency, locked_until, source_symbol)
            VALUES (?, ?, ?)
            ON CONFLICT(currency) DO UPDATE SET
                locked_until = excluded.locked_until,
                source_symbol = excluded.source_symbol
            """,
            [(currency, locked_until, clean_symbol) for currency in currencies],
        )
        connection.commit()
        return True, "Five-minute currency burst reserved.", locked_until
    except Exception:
        connection.rollback()
        raise
    finally:
        connection.close()


initialize_state_db()
market_data.initialize_market_data_db(STATE_DB_PATH)


def build_event_windows(events: list[datetime]) -> list[tuple[datetime, datetime]]:
    """Each news event gets its own window; overlapping windows are handled
    by checking membership individually rather than merging into one span."""
    windows = [
        (
            event_dt + timedelta(minutes=WINDOW_LEAD_MINUTES),
            event_dt + timedelta(hours=WINDOW_TRAIL_HOURS),
        )
        for event_dt in events
    ]
    return sorted(windows)


def is_alert_allowed(symbol: str, now_ny: datetime) -> tuple[bool, str]:
    currencies = parse_symbol(symbol)
    if currencies is None:
        return False, f"Cannot parse symbol '{symbol}'"

    base, quote = currencies
    all_events = get_news_events()

    symbol_clean = normalize_symbol(symbol)
    direct_currencies = {base, quote}

    relevant: list[datetime] = []
    for currency, event_dt in all_events:
        direct_match = currency in direct_currencies
        correlated_match = (
            ENABLE_CORRELATED_NEWS
            and symbol_clean in CORRELATED_NEWS_UNLOCKS.get(currency, [])
        )
        if direct_match or correlated_match:
            relevant.append(event_dt)

    if not relevant:
        return False, (
            f"No high/medium-impact news this week for {base} or {quote} "
            "(direct or correlated). Alerts blocked — window has not opened."
        )

    windows = build_event_windows(relevant)

    for start, end in windows:
        if start <= now_ny <= end:
            return True, (
                f"Inside window [{start.strftime('%Y-%m-%d %H:%M')} - "
                f"{end.strftime('%Y-%m-%d %H:%M')} NY]."
            )

    upcoming = [w for w in windows if now_ny < w[0]]
    if upcoming:
        start, _ = min(upcoming)
        wait_secs = int((start - now_ny).total_seconds())
        return False, (
            f"Too early — next window opens at {start.strftime('%Y-%m-%d %H:%M')} NY "
            f"({wait_secs}s from now)."
        )

    last_end = max(end for _, end in windows)
    return False, (
        f"All news windows for {base}/{quote} have closed (last one ended "
        f"{last_end.strftime('%Y-%m-%d %H:%M')} NY). Next window opens with new news."
    )


def extract_symbol_from_text(body: str) -> str:
    parts = body.strip().split()
    return parts[1] if len(parts) >= 2 else ""


def forward_alert(body: str | dict, is_text: bool) -> requests.Response:
    if is_text:
        return requests.post(
            FORWARD_WEBHOOK_URL,
            data=body if isinstance(body, str) else "",
            timeout=10,
            headers={"Content-Type": "text/plain"},
        )
    return requests.post(
        FORWARD_WEBHOOK_URL,
        json=body,
        timeout=10,
        headers={"Content-Type": "application/json"},
    )


def assess_volatility(symbol: str) -> dict[str, object]:
    """Evaluate the newest broker snapshot for one normalized FX pair."""
    normalized = market_data.normalize_pair(symbol)
    snapshot = market_data.load_market_snapshot(STATE_DB_PATH, normalized)
    return volatility_engine.evaluate_market(
        snapshot,
        symbol=normalized,
        thresholds=VOL_THRESHOLDS,
        max_age_seconds=VOL_MARKET_DATA_MAX_AGE_SECONDS,
        max_quote_age_seconds=VOL_MAX_QUOTE_AGE_SECONDS,
        absolute_max_spread_pips=VOL_SPREAD_MAX_PIPS.get(normalized),
    )


def volatility_route_allowed(result: dict[str, object]) -> bool:
    """Allow a no-news route only for active-or-higher valid volatility."""
    return (
        bool(result.get("allowed"))
        and result.get("classification") in VOLATILITY_ONLY_CLASSIFICATIONS
    )


@app.route("/market-data", methods=["POST"])
def receive_market_data():
    """Accept authenticated snapshots from the standalone MT4 sender."""
    if not MARKET_DATA_SECRET:
        log.error("MARKET_DATA_SECRET is not configured; market data is disabled")
        return jsonify({"status": "error", "message": "Market-data receiver is not configured"}), 503

    provided = request.headers.get("X-Market-Data-Secret", "")
    if not hmac.compare_digest(provided, MARKET_DATA_SECRET):
        log.warning("Market-data request rejected: invalid authentication")
        return jsonify({"status": "unauthorized"}), 401

    payload = request.get_json(silent=True)
    if payload is None:
        return jsonify({"status": "error", "message": "A JSON request body is required"}), 400
    try:
        sent_at, symbols = market_data.validate_market_batch(payload)
        count = market_data.store_market_batch(
            STATE_DB_PATH, sent_at, symbols
        )
    except market_data.MarketDataError as exc:
        return jsonify({"status": "error", "message": str(exc)}), 400
    except (sqlite3.Error, OSError):
        log.exception("Could not persist incoming MT4 market data")
        return jsonify({"status": "error", "message": "Market data could not be stored"}), 503

    log.info(
        "Market data received | symbols=%d | mode=%s",
        count,
        VOLATILITY_GATE_MODE,
    )
    return jsonify(
        {
            "status": "accepted",
            "symbols_received": count,
            "received_at_utc": datetime.now(UTC_TZ).isoformat(),
        }
    ), 200


@app.route("/webhook", methods=["POST"])
def webhook():
    if WEBHOOK_SECRET:
        provided = request.args.get("secret") or request.headers.get("X-Webhook-Secret", "")
        if provided != WEBHOOK_SECRET:
            log.warning("Webhook received with invalid secret")
            return jsonify({"status": "unauthorized"}), 401

    raw_body = request.data.decode("utf-8").strip()

    content_type = request.content_type or ""
    is_text = not raw_body.startswith("{") and "json" not in content_type.lower()

    if is_text:
        symbol = extract_symbol_from_text(raw_body)
        if not symbol:
            log.warning("Could not extract symbol from plain-text body: %r", raw_body)
            return jsonify({"status": "blocked", "reason": "Could not parse symbol from message"}), 200
    else:
        try:
            payload = json.loads(raw_body)
        except Exception as exc:
            log.error("Failed to parse JSON body: %s", exc)
            return jsonify({"status": "error", "message": "Invalid JSON body"}), 400
        symbol = payload.get("symbol") or payload.get("ticker") or ""
        if not symbol:
            log.warning("JSON payload missing 'symbol' field: %s", payload)
            return jsonify({"status": "blocked", "reason": "No symbol in payload"}), 200

    try:
        cooldown_reason = get_symbol_cooldown_reason(symbol)
    except (sqlite3.Error, OSError):
        log.exception("Cooldown state unavailable — blocking alert")
        return jsonify({
            "status": "error",
            "message": "Cooldown state unavailable; alert was not forwarded",
        }), 503

    if cooldown_reason:
        log.info("Alert blocked | symbol=%s | %s", symbol, cooldown_reason)
        return jsonify({"status": "blocked", "reason": cooldown_reason}), 200

    now_ny = datetime.now(NY_TZ)
    news_allowed, news_reason = is_alert_allowed(symbol, now_ny)
    volatility_result = None
    volatility_summary = None
    volatility_route_passes = False

    if VOLATILITY_GATE_MODE != "off":
        volatility_result = assess_volatility(symbol)
        volatility_route_passes = volatility_route_allowed(volatility_result)
        volatility_summary = {
            "classification": volatility_result["classification"],
            "reasons": volatility_result["reasons"],
            "metrics": volatility_result["metrics"],
        }
        log.info(
            "Volatility gate | mode=%s | symbol=%s | route_allowed=%s | "
            "classification=%s | reasons=%s | metrics=%s",
            VOLATILITY_GATE_MODE,
            symbol,
            volatility_route_passes,
            volatility_result["classification"],
            json.dumps(volatility_result["reasons"], separators=(",", ":")),
            json.dumps(volatility_result["metrics"], separators=(",", ":"), sort_keys=True),
        )

    if news_allowed:
        allowed = True
        decision_source = "news"
        reason = news_reason
    elif VOLATILITY_GATE_MODE == "enforce" and volatility_route_passes:
        allowed = True
        decision_source = "volatility"
        reason = (
            f"News filter did not allow this alert. Volatility-only route passed "
            f"with {volatility_result['classification']} volatility."
        )
    else:
        allowed = False
        decision_source = None
        reason = news_reason
        if volatility_result is not None:
            classification = volatility_result["classification"]
            if not volatility_route_passes:
                reason += (
                    " Volatility-only route requires active, high, or strong "
                    f"volatility with valid data and acceptable spread; current "
                    f"classification is {classification}."
                )
            if VOLATILITY_GATE_MODE == "shadow" and volatility_route_passes:
                log.info(
                    "Volatility-only shadow result | symbol=%s | would_allow=true",
                    symbol,
                )

    log.info(
        "Alert | symbol=%s | format=%s | time_ny=%s | allowed=%s | source=%s | %s",
        symbol,
        "text" if is_text else "json",
        now_ny.strftime("%Y-%m-%d %H:%M:%S"),
        allowed,
        decision_source or "none",
        reason,
    )

    if not allowed:
        blocked = {"status": "blocked", "reason": reason}
        if volatility_summary is not None:
            blocked["volatility"] = volatility_summary
            blocked["volatility_would_allow"] = volatility_route_passes
        return jsonify(blocked), 200

    if not FORWARD_WEBHOOK_URL:
        log.error("FORWARD_WEBHOOK_URL is not set — cannot forward alert")
        return jsonify({"status": "error", "message": "FORWARD_WEBHOOK_URL not configured"}), 500

    # Reserve before forwarding so simultaneous requests handled by separate
    # Gunicorn workers cannot both pass with a shared currency.
    try:
        reserved, cooldown_reason, locked_until = reserve_symbol_currencies(symbol)
    except (sqlite3.Error, OSError):
        log.exception("Cooldown state unavailable — blocking alert")
        return jsonify({
            "status": "error",
            "message": "Cooldown state unavailable; alert was not forwarded",
        }), 503

    if not reserved:
        log.info("Alert blocked | symbol=%s | %s", symbol, cooldown_reason)
        return jsonify({"status": "blocked", "reason": cooldown_reason}), 200

    try:
        forward_body = raw_body if is_text else payload
        resp = forward_alert(forward_body, is_text=is_text)
        log.info("Forwarded alert for %s — upstream status %s", symbol, resp.status_code)
        return jsonify({
            "status": "forwarded",
            "reason": reason,
            "decision_source": decision_source,
            "upstream_status": resp.status_code,
            "currency_cooldown_until_utc": datetime.fromtimestamp(
                locked_until, tz=UTC_TZ
            ).isoformat(),
        }), 200
    except requests.RequestException as exc:
        # Keep the cooldown after a timeout: the bridge may have received the
        # request even if this service did not receive its response.
        log.error("Failed to forward alert: %s", exc)
        return jsonify({"status": "error", "message": str(exc)}), 502


@app.route("/status", methods=["GET"])
def status():
    now_ny = datetime.now(NY_TZ)
    today_str = now_ny.strftime("%Y-%m-%d")
    all_events = get_news_events()

    by_currency: dict[str, list[str]] = {}
    for currency, event_dt in all_events:
        if event_dt.strftime("%Y-%m-%d") == today_str:
            by_currency.setdefault(currency, []).append(event_dt.strftime("%H:%M"))

    test_pairs = ["EURUSD", "GBPUSD", "USDJPY", "AUDUSD", "NZDUSD", "USDCAD", "USDCHF",
                  "GBPJPY", "EURJPY", "AUDNZD"]
    windows = {}
    active_cooldowns = get_active_currency_cooldowns()
    for sym in test_pairs:
        allowed, reason = is_alert_allowed(sym, now_ny)
        currencies = parse_symbol(sym) or ()
        locked = [
            currency for currency in currencies if currency in active_cooldowns
        ]
        if locked:
            allowed = False
            reason = get_symbol_cooldown_reason(sym) or reason
        windows[sym] = {"allowed": allowed, "reason": reason}

    cache_age_str = None
    if _cache_fetched_at:
        age_secs = int((datetime.now(UTC_TZ) - _cache_fetched_at).total_seconds())
        cache_age_str = f"{age_secs}s ago"

    return jsonify({
        "now_ny": now_ny.strftime("%Y-%m-%d %H:%M:%S %Z"),
        "data_source": {
            "feed": FF_FEED_URL,
            "status": _cache_status,
            "last_fetched": cache_age_str,
            "cache_ttl_seconds": CACHE_TTL_SECONDS,
        },
        "news_today": by_currency,
        "windows": windows,
        "currency_cooldowns": [
            {
                "currency": currency,
                "locked_by": lock["source_symbol"],
                "locked_until_utc": datetime.fromtimestamp(
                    float(lock["locked_until"]), tz=UTC_TZ
                ).isoformat(),
                "remaining_seconds": max(
                    0, int(float(lock["locked_until"]) - time.time())
                ),
            }
            for currency, lock in active_cooldowns.items()
        ],
        "volatility_gate": {
            "mode": VOLATILITY_GATE_MODE,
            "market_data_receiver_configured": bool(MARKET_DATA_SECRET),
            "market_data_max_age_seconds": VOL_MARKET_DATA_MAX_AGE_SECONDS,
            "max_quote_age_seconds": VOL_MAX_QUOTE_AGE_SECONDS,
            "spread_limits_configured": len(VOL_SPREAD_MAX_PIPS),
            "market_data": market_data.get_market_data_summary(STATE_DB_PATH),
        },
    })


@app.route("/health", methods=["GET"])
def health():
    return jsonify({"status": "ok"}), 200


if __name__ == "__main__":
    port = int(os.getenv("PORT", 5000))
    app.run(host="0.0.0.0", port=port, debug=False)
