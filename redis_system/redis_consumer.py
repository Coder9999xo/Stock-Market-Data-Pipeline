"""
REDIS MARKET DATA RECORDER — V2.1
redis_system/redis_consumer.py — Redis Stream Consumer

What this script does
----------------------
Reads live tick entries from the Redis Stream published by
redis_producer.py, deserialises each payload, routes option
ticks through the Black-Scholes engine, and writes enriched
analytics CSVs — identical output to base_system/worker.py
Stage 2, but delivered via Redis Streams instead of an
in-process queue.

Redis Streams architecture preserved
--------------------------------------
- XREADGROUP with consumer groups — acknowledged delivery,
  no silent tick drops, future multi-consumer ready
- XACK after each batch — entries leave the pending list
  only after confirmed processing
- Connection pooling — one persistent socket, no per-tick
  connection overhead

Output files (matching base_system naming exactly)
----------------------------------------------------
  RELIANCE_equity_YYYYMMDD.csv
  RELIANCE_PE_1310_FnO_analytics_YYYYMMDD.csv

No benchmark CSVs. No telemetry columns.

Usage
-----
Spawned automatically by redis_launcher.py.
Manual run:
  (venv) python redis_system/redis_consumer.py
         --tokens 1499325,141548
         --stream-key ticks:RELIANCE_PE_20260714
         --layout SPLIT
"""

import argparse
import csv
import logging
import math
import os
import sys
import time 
import threading
from dataclasses import dataclass, fields
from datetime import datetime, date
from pathlib import Path

import redis


# =================================================================
# SECTION 1 — CONFIGURATION
# =================================================================

REDIS_HOST    = "127.0.0.1"
REDIS_PORT    = 6379
REDIS_DB      = 0

STREAM_KEY    = "ticks:default"   #set dynamically in main()
GROUP_NAME    = "redis_consumers"

FETCH_COUNT     = 10     # entries per XREADGROUP call
BLOCK_MS        = 100    # ms to block waiting for new entries
CSV_FLUSH_EVERY = 5      # flush frequently — avoids loss on low tick volume

OUTPUT_DIR = Path(".")

# Set in main() after args parsed — named to match base_system output style
ANALYTICS_CSV: Path = Path("redis_options_analytics.csv")

# Token metadata registry — populated at startup from env vars
TOKEN_REGISTRY: dict[int, dict] = {}

# Risk-free rate for Black-Scholes (91-day T-bill rate)
RISK_FREE_RATE = 0.065

# Spot price cache: symbol -> latest LTP in rupees
# Written by equity ticks in Stage 1 path, read by options math
# Spot price shared across all consumer processes via Redis Hash
SPOT_CACHE_PREFIX = "spot:"
_redis_client: "redis.Redis | None" = None   # set in main() after connect


# =================================================================
# SECTION 2 — LOGGING & ARGS
# =================================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("redis_consumer")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Redis Stream Consumer")
    parser.add_argument("--stream-key", default="ticks:default",
                        help="Redis stream key to consume from")
    parser.add_argument("--tokens",     required=True,
                        help="Comma-separated instrument token IDs")
    parser.add_argument("--layout",     default="SPLIT",
                        choices=["SPLIT", "COMBINED"],
                        help="SPLIT = one CSV per instrument, COMBINED = one CSV")
    parser.add_argument("--consumer-id", default="c1",
                        help="Unique consumer ID e.g. c1 c2 — used in output filenames")
    return parser.parse_args()


# =================================================================
# SECTION 3 — TOKEN REGISTRY
#
# Reads ARROW_TOKEN_{token}_META env vars injected by redis_launcher.
# Format: SYMBOL|TYPE|STRIKE|EXPIRY
# Example: RELIANCE|PE|1310.00|28-Jul-2026
#
# If the env var is missing, logs a warning and defaults to UNKNOWN
# so the consumer continues rather than crashing.
# =================================================================

def build_token_registry(tokens: list[int]) -> None:
    for token in tokens:
        meta = os.environ.get(f"ARROW_TOKEN_{token}_META", "")
        if meta:
            parts = meta.split("|")
            if len(parts) >= 4:
                TOKEN_REGISTRY[token] = {
                    "symbol": parts[0],
                    "type":   parts[1],
                    "strike": parts[2],
                    "expiry": parts[3],
                }
            else:
                log.warning(
                    "Token %d META malformed: '%s' — expected SYMBOL|TYPE|STRIKE|EXPIRY",
                    token, meta,
                )
                TOKEN_REGISTRY[token] = {
                    "symbol": str(token), "type": "UNKNOWN",
                    "strike": "0", "expiry": "",
                }
        else:
            log.warning(
                "No META env var found for token %d "
                "(ARROW_TOKEN_%d_META not set). Defaulting to UNKNOWN.",
                token, token,
            )
            TOKEN_REGISTRY[token] = {
                "symbol": str(token), "type": "UNKNOWN",
                "strike": "0", "expiry": "",
            }

    log.info("Token registry loaded: %d instruments", len(TOKEN_REGISTRY))
    for t, info in TOKEN_REGISTRY.items():
        log.info("  %d -> %s (%s)", t, info["symbol"], info["type"])


# =================================================================
# SECTION 4 — DATA SCHEMA
# Matches worker.py GreeksRow exactly — same columns, same order.
# =================================================================

@dataclass
class EquityRow:
    received_at:     str
    token:           int
    symbol:          str
    ltp_rupees:      float
    net_change:      float
    open:            float | None
    high:            float | None
    low:             float | None
    close:           float | None
    volume:          int
    avg_price:       float | None
    t1_arrival:      float = 0.0
    t2_write:        float = 0.0

    @classmethod
    def headers(cls) -> list[str]:
        return [f.name for f in fields(cls)]

    def to_row(self) -> list:
        return [getattr(self, f.name) for f in fields(self)]


@dataclass
class GreeksRow:
    received_at:          str
    token:                int
    symbol:               str
    ltp_rupees:           float
    underlying_rupees:    float
    strike_rupees:        float
    expiry:               str
    time_to_expiry_years: float
    implied_volatility:   float | None
    delta:                float | None
    gamma:                float | None
    theta:                float | None
    vega:                 float | None
    open:                 float | None
    high:                 float | None
    low:                  float | None
    close:                float | None
    avg_price:            float | None
    t1_arrival:           float = 0.0
    t2_write:             float = 0.0

    @classmethod
    def headers(cls) -> list[str]:
        return [f.name for f in fields(cls)]

    def to_row(self) -> list:
        return [getattr(self, f.name) for f in fields(self)]


# =================================================================
# SECTION 5 — BLACK-SCHOLES ENGINE
# Identical to worker.py — same math, same convergence guards.
# All price inputs must be in rupees (SDK paise / 100).
# =================================================================

def _norm_cdf(x: float) -> float:
    return 0.5 * math.erfc(-x / math.sqrt(2))


def _norm_pdf(x: float) -> float:
    return math.exp(-0.5 * x * x) / math.sqrt(2 * math.pi)


def _bs_price(S, K, T, sigma, r, flag) -> float:
    if T <= 0 or sigma <= 0:
        return max(0.0, (S - K) if flag == "c" else (K - S))
    d1 = (math.log(S / K) + (r + 0.5 * sigma ** 2) * T) / (sigma * math.sqrt(T))
    d2 = d1 - sigma * math.sqrt(T)
    if flag == "c":
        return S * _norm_cdf(d1) - K * math.exp(-r * T) * _norm_cdf(d2)
    return K * math.exp(-r * T) * _norm_cdf(-d2) - S * _norm_cdf(-d1)


def _bs_vega(S, K, T, sigma, r) -> float:
    if T <= 0 or sigma <= 0:
        return 0.0
    d1 = (math.log(S / K) + (r + 0.5 * sigma ** 2) * T) / (sigma * math.sqrt(T))
    return S * _norm_pdf(d1) * math.sqrt(T)


def calculate_iv(
    market_price: float, spot: float, strike: float,
    tte: float, rate: float, flag: str,
) -> float | None:
    if tte <= 0 or market_price <= 0 or spot <= 0 or strike <= 0:
        return None
    sigma = 0.20
    for _ in range(100):
        try:
            error = _bs_price(spot, strike, tte, sigma, rate, flag) - market_price
            vega  = _bs_vega(spot, strike, tte, sigma, rate)
            if abs(error) < 1e-4:
                return sigma
            if abs(vega) < 1e-6:
                return None
            sigma -= error / vega
            if not (0.001 < sigma < 20.0):
                return None
        except (ValueError, ZeroDivisionError, OverflowError, FloatingPointError):
            return None
    return None


def calculate_greeks(
    spot: float, strike: float, tte: float,
    sigma: float, rate: float, flag: str,
) -> dict:
    result = {"delta": None, "gamma": None, "theta": None, "vega": None}
    try:
        if tte <= 0 or sigma <= 0:
            return result
        sqrt_t = math.sqrt(tte)
        d1     = (math.log(spot / strike) + (rate + 0.5 * sigma ** 2) * tte) / (sigma * sqrt_t)
        d2     = d1 - sigma * sqrt_t
        pdf_d1 = _norm_pdf(d1)
        exp_rt = math.exp(-rate * tte)
        result["delta"] = _norm_cdf(d1) if flag == "c" else _norm_cdf(d1) - 1.0
        result["gamma"] = pdf_d1 / (spot * sigma * sqrt_t)
        result["vega"]  = spot * pdf_d1 * sqrt_t / 100
        theta_base = -(spot * pdf_d1 * sigma) / (2 * sqrt_t)
        if flag == "c":
            theta_base -= rate * strike * exp_rt * _norm_cdf(d2)
        else:
            theta_base += rate * strike * exp_rt * _norm_cdf(-d2)
        result["theta"] = theta_base / 365
    except (ValueError, ZeroDivisionError, OverflowError, FloatingPointError):
        pass
    return result


# =================================================================
# SECTION 6 — CSV PATH RESOLVER
# Mirrors worker.py resolve_csv_path() naming exactly so output
# files are consistent between base_system and redis_system.
#
# SPLIT mode:
#   Equity  -> RELIANCE_equity_20260714.csv
#   CE/PE   -> RELIANCE_PE_1310_FnO_analytics_20260714.csv
#   FUT     -> RELIANCE_FUT_analytics_20260714.csv
#
# COMBINED mode:
#   All tokens -> redis_combined_20260714.csv
# =================================================================

def resolve_csv_path(token: int, layout: str, consumer_id: str = "") -> Path:
    date_str   = datetime.now().strftime("%Y%m%d")
    sys_name   = os.environ.get("SYSTEM_NAME", "")
    cons_tag   = f"_{consumer_id}" if consumer_id else ""
    sys_tag    = f"_{sys_name}"    if sys_name    else ""
    system_prefix = f"{sys_tag}{cons_tag}"

    if layout == "COMBINED":
        return OUTPUT_DIR / f"redis_combined{system_prefix}_{date_str}.csv"

    info   = TOKEN_REGISTRY.get(token, {})
    symbol = info.get("symbol", str(token))
    itype  = info.get("type",   "UNKNOWN")
    strike = info.get("strike", "")

    if itype == "EQUITY":
        return OUTPUT_DIR / f"{symbol}_equity{system_prefix}_{date_str}.csv"

    elif itype in ("CE", "PE"):
        try:
            strike_int = str(int(float(strike)))
        except (ValueError, TypeError):
            strike_int = "0"
        return OUTPUT_DIR / f"{symbol}_{itype}_{strike_int}_FnO_analytics{system_prefix}_{date_str}.csv"

    elif itype == "FUT":
        return OUTPUT_DIR / f"{symbol}_FUT_analytics{system_prefix}_{date_str}.csv"

    return OUTPUT_DIR / f"{symbol}_{itype}_analytics{system_prefix}_{date_str}.csv"


# =================================================================
# SECTION 7 — PAYLOAD DESERIALISER
# Converts flat Redis Stream string map back to typed values.
# Safe getters on every field — a corrupt entry must never
# crash the consumer loop.
# =================================================================

def _safe_float(d: dict, key: str, default: float = 0.0) -> float:
    try:
        return float(d.get(key, default))
    except (ValueError, TypeError):
        return default


def _safe_int(d: dict, key: str, default: int = 0) -> int:
    try:
        return int(float(d.get(key, default)))
    except (ValueError, TypeError):
        return default


def deserialise(entry_id: str, fields_map: dict) -> dict:
    return {
        "entry_id":   entry_id,
        "t1_arrival": _safe_float(fields_map, "t1_arrival"),
        "token":      _safe_int(fields_map,   "token"),
        "ltp":        _safe_float(fields_map, "ltp"),
        "net_change": _safe_float(fields_map, "net_change"),
        "open":       _safe_float(fields_map, "open"),
        "high":       _safe_float(fields_map, "high"),
        "low":        _safe_float(fields_map, "low"),
        "close":      _safe_float(fields_map, "close"),
        "volume":     _safe_int(fields_map,   "volume"),
        "avg_price":  _safe_float(fields_map, "avg_price"),
    }


# =================================================================
# SECTION 8 — TICK PROCESSOR
#
# Equity ticks   -> update spot price cache only
# Options ticks  -> run Black-Scholes, return GreeksRow
# All prices arrive in paise from producer — divide by 100 here.
# =================================================================

def process_tick(tick: dict) -> EquityRow | GreeksRow | None:
    token      = tick["token"]
    info       = TOKEN_REGISTRY.get(token, {})
    itype      = info.get("type", "UNKNOWN")
    ltp_rupees = tick["ltp"] / 100.0

    # ── Equity: update spot cache + write raw row ─────────────────
    if itype == "EQUITY":
        if ltp_rupees <= 0:
            return None
        
        sym = info.get("symbol", str(token))
        if _redis_client:
            _redis_client.set(f"{SPOT_CACHE_PREFIX}{sym}", str(ltp_rupees))
        log.info("[%s EQUITY] LTP: %.2f", sym, ltp_rupees)
        return EquityRow(
            received_at=datetime.now().isoformat(timespec="microseconds"),
            token=token,
            symbol=sym,
            ltp_rupees=ltp_rupees,
            net_change=tick.get("net_change", 0.0),
            open=round(tick["open"]      / 100, 2) if tick["open"]      is not None else None,
            high=round(tick["high"]      / 100, 2) if tick["high"]      is not None else None,
            low=round(tick["low"]        / 100, 2) if tick["low"]       is not None else None,
            close=round(tick["close"]    / 100, 2) if tick["close"]     is not None else None,
            volume=tick.get("volume", 0),
            avg_price=round(tick["avg_price"] / 100, 2) if tick["avg_price"] else None,
            t1_arrival=float(tick.get("t1_arrival") or 0.0),
        )

    # ── Options: calculate Greeks ─────────────────────────────────
    if itype not in ("CE", "PE"):
        return None
    if ltp_rupees <= 0:
        return None

    symbol = info.get("symbol", "")
    flag   = "c" if itype == "CE" else "p"

    spot = None
    if _redis_client:
        _val = _redis_client.get(f"{SPOT_CACHE_PREFIX}{symbol}")
        if _val is not None:
            try:
                spot = float(_val)
            except ValueError:
                spot = None

    if spot is None:
        log.warning(
            "Spot price for %s not in cache yet. "
            "Ensure the equity token is included in this session.",
            symbol,
        )
        return None

    try:
        strike     = float(info.get("strike", 0))
        expiry_str = info.get("expiry", "")
        expiry_date = datetime.strptime(expiry_str, "%d-%b-%Y").date()
        tte = max((expiry_date - date.today()).days / 365.0, 0.0)
    except (ValueError, TypeError):
        log.warning("Cannot parse expiry '%s' for token %d", info.get("expiry"), token)
        return None

    if strike <= 0 or tte <= 0:
        return None

    iv     = calculate_iv(ltp_rupees, spot, strike, tte, RISK_FREE_RATE, flag)
    greeks = {"delta": None, "gamma": None, "theta": None, "vega": None}
    if iv is not None:
        greeks = calculate_greeks(spot, strike, tte, iv, RISK_FREE_RATE, flag)

    def r6(v):
        return round(v, 6) if v is not None else None

    if iv:
        log.info(
            "[%s_%s_%s] IV: %.2f%% | Delta: %.4f | Gamma: %.5f | Theta: %.4f | Vega: %.4f",
            symbol, itype, int(strike), iv * 100,
            greeks["delta"] or 0, greeks["gamma"] or 0,
            greeks["theta"] or 0, greeks["vega"]  or 0,
        )

    return GreeksRow(
        received_at=datetime.now().isoformat(timespec="microseconds"),
        token=token,
        symbol=f"{symbol}_{itype}_{int(strike)}",
        ltp_rupees=round(ltp_rupees, 2),
        underlying_rupees=round(spot, 2),
        strike_rupees=strike,
        expiry=expiry_str,
        time_to_expiry_years=round(tte, 6),
        implied_volatility=r6(iv),
        delta=r6(greeks["delta"]),
        gamma=r6(greeks["gamma"]),
        theta=r6(greeks["theta"]),
        vega=r6(greeks["vega"]),
        open=round(tick["open"]      / 100, 2) if tick["open"]      is not None else None,
        high=round(tick["high"]      / 100, 2) if tick["high"]      is not None else None,
        low=round(tick["low"]        / 100, 2) if tick["low"]       is not None else None,
        close=round(tick["close"]    / 100, 2) if tick["close"]     is not None else None,
        avg_price=round(tick["avg_price"] / 100, 2) if tick["avg_price"] else None,
        t1_arrival=float(tick.get("t1_arrival") or 0.0),
    )


# =================================================================
# SECTION 9 — BATCHED CSV WRITER
# Buffers rows in memory and flushes every CSV_FLUSH_EVERY rows.
# Per-token file routing handled via resolve_csv_path().
# =================================================================
class BatchedCsvWriter:
    """
    Flushes to disk when either:
      - batch reaches flush_every rows  (size trigger)
      - 10ms elapses since last flush   (time trigger)
    A background daemon thread handles the time trigger so the
    main consume loop never blocks waiting for a timeout.
    A threading.Lock guards _batches so both threads can safely
    read and write without corrupting data mid-flush.
    """

    FLUSH_INTERVAL_S = 0.01   # 10ms timeout trigger

    def __init__(self, flush_every: int = CSV_FLUSH_EVERY):
        self._flush_every = flush_every
        self._batches: dict[str, dict] = {}
        self._lock = threading.Lock()

        # Background timer thread — flushes whatever is buffered every 10ms
        self._stop_event = threading.Event()
        self._timer_thread = threading.Thread(
            target=self._timer_flush_loop,
            name="csv-timer-flush",
            daemon=True,
        )
        self._timer_thread.start()

    def append(self, token: int, layout: str,
               row_obj: EquityRow | GreeksRow, consumer_id: str = "") -> None:
        path_str = str(resolve_csv_path(token, layout, consumer_id))
        with self._lock:
            if path_str not in self._batches:
                self._batches[path_str] = {
                    "header": row_obj.headers(),
                    "rows":   [],
                }
            self._batches[path_str]["rows"].append(row_obj.to_row())
            # Size trigger — flush immediately if batch is full
            if len(self._batches[path_str]["rows"]) >= self._flush_every:
                self._flush_path_locked(path_str)

    def flush_all(self) -> None:
        """Final flush — called on shutdown. Also stops the timer thread."""
        self._stop_event.set()
        with self._lock:
            for path_str in list(self._batches.keys()):
                self._flush_path_locked(path_str)

    def _timer_flush_loop(self) -> None:
        """Time trigger — wakes every 10ms and flushes whatever is buffered."""
        while not self._stop_event.wait(timeout=self.FLUSH_INTERVAL_S):
            with self._lock:
                for path_str in list(self._batches.keys()):
                    self._flush_path_locked(path_str)

    def _flush_path_locked(self, path_str: str) -> None:
        """Must be called with self._lock held."""
        entry = self._batches.get(path_str)
        if not entry or not entry["rows"]:
            return

        path         = Path(path_str)
        write_header = not path.exists()

        # Stamp t2_write at flush time (BENCHMARK_MODE only)
        if os.environ.get("BENCHMARK_MODE") == "1":
            now = time.time()
            for r in entry["rows"]:
                if not r[-2] or r[-2] == 0.0:
                    r[-2] = now
                r[-1] = now

        try:
            with open(path, "a", newline="") as fh:
                writer = csv.writer(fh)
                if write_header:
                    writer.writerow(entry["header"])
                writer.writerows(entry["rows"])
        except OSError as exc:
            log.error("[ERROR] CSV write failure (%s): %s", path.name, exc)

        self._batches[path_str]["rows"] = []

# =================================================================
# SECTION 10 — CONSUMER GROUP SETUP
# =================================================================

def setup_consumer_group(r: redis.Redis) -> None:
    try:
        r.xgroup_create(
            name=STREAM_KEY,
            groupname=GROUP_NAME,
            id="$",
            mkstream=True,
        )
        log.info("Consumer group '%s' created.", GROUP_NAME)
    except redis.exceptions.ResponseError as exc:
        if "BUSYGROUP" in str(exc):
            log.info("Consumer group '%s' already exists. Resuming.", GROUP_NAME)
        else:
            raise


# =================================================================
# SECTION 11 — MAIN CONSUME LOOP
# =================================================================

def consume_loop(r: redis.Redis, layout: str, consumer_id: str = "c1") -> None:
    writer          = BatchedCsvWriter()
    pending_options: list[dict] = []   # holds options ticks waiting for spot price
    total_consumed  = 0
    total_acked     = 0

    log.info("Consumer loop started.")
    log.info("Stream    : %s", STREAM_KEY)
    log.info("Layout    : %s", layout)
    log.info("Press Ctrl-C to stop.")
    print()

    try:
        while True:
            results = r.xreadgroup(
                groupname=GROUP_NAME,
                consumername=consumer_id,
                streams={STREAM_KEY: ">"},
                count=FETCH_COUNT,
                block=BLOCK_MS,
            )

            if not results:
                continue

            for _stream_name, entries in results:
                ids_to_ack = []

                for entry_id, fields_map in entries:
                    tick = deserialise(entry_id, fields_map)
                    try:
                        result_row = process_tick(tick)
                    except Exception as exc:
                        log.error("process_tick error on token %s: %s — skipping tick",
                                  tick.get("token"), exc, exc_info=True)
                        result_row = None
                    if result_row is not None:
                        writer.append(tick["token"], layout, result_row, consumer_id)
                        # If this was an equity tick, retry any buffered options
                        if isinstance(result_row, EquityRow):
                            still_pending = []
                            for opt_tick in pending_options:
                                retry = process_tick(opt_tick)
                                if retry is not None:
                                    writer.append(opt_tick["token"], layout, retry, consumer_id)
                                else:
                                    still_pending.append(opt_tick)
                            pending_options = still_pending
                    else:
                        # None means spot not cached yet — buffer if options type
                        info  = TOKEN_REGISTRY.get(tick["token"], {})
                        itype = info.get("type", "UNKNOWN")
                        if itype in ("CE", "PE"):
                            pending_options.append(tick)

                    ids_to_ack.append(entry_id)
                    total_consumed += 1

                # Acknowledge entire batch in one XACK call
                if ids_to_ack:
                    r.xack(STREAM_KEY, GROUP_NAME, *ids_to_ack)
                    total_acked += len(ids_to_ack)

                if total_consumed % 100 == 0 and total_consumed > 0:
                    log.info(
                        "[PROGRESS] Consumed: %d | Acked: %d",
                        total_consumed, total_acked,
                    )

    except KeyboardInterrupt:
        log.info("Stop signal received.")

    finally:
        writer.flush_all()
        log.info("Final flush complete.")
        log.info("Total consumed : %d", total_consumed)
        log.info("Total acked    : %d", total_acked)


# =================================================================
# SECTION 12 — MAIN
# =================================================================

def main() -> None:
    global STREAM_KEY, _redis_client, GROUP_NAME

    args       = parse_args()
    STREAM_KEY = args.stream_key
    GROUP_NAME = f"grp_{STREAM_KEY.replace(':', '_').replace('.', '_')}"
    consumer_name = args.consumer_id

    tokens = [int(t.strip()) for t in args.tokens.split(",") if t.strip()]

    print()
    print("=" * 55)
    print("  REDIS CONSUMER — Stream Tick Processor")
    print("=" * 55)
    print()

    # Validate credentials (needed for token registry env vars)
    required = [
        "ARROW_APP_ID", "ARROW_USER_ID", "ARROW_PASSWORD",
        "ARROW_APP_SECRET", "ARROW_TOTP_SECRET",
    ]
    missing = [k for k in required if not os.environ.get(k)]
    if missing:
        log.error("Missing credentials: %s", ", ".join(missing))
        sys.exit(1)

    # Build token registry from env vars injected by launcher
    build_token_registry(tokens)

    # Connect to Redis
    log.info("Connecting to Redis at %s:%d...", REDIS_HOST, REDIS_PORT)
    try:
        pool = redis.ConnectionPool(
            host=REDIS_HOST,
            port=REDIS_PORT,
            db=REDIS_DB,
            max_connections=4,
            socket_connect_timeout=5,
            socket_timeout=5,
            decode_responses=True,
        )
        r = redis.Redis(connection_pool=pool)
        r.ping()
        _redis_client = r
        log.info("Redis connection OK.")
    except redis.exceptions.ConnectionError as exc:
        log.error("Cannot connect to Redis: %s", exc)
        log.error("Start Redis in WSL2:  sudo service redis-server start")
        sys.exit(1)

    setup_consumer_group(r)
    consume_loop(r, args.layout, args.consumer_id)


if __name__ == "__main__":
    main()