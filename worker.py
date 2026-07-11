"""
MARKET DATA RECORDER — V0.1
worker.py — Multi-Threaded Data Collection Worker

Spawned by launcher.py as an independent OS process.
Handles WebSocket streaming, raw CSV writing, and
optional Black-Scholes Greeks calculation for options.

Arguments (passed by launcher.py automatically):
  --tokens   Comma-separated list of instrument tokens
  --layout   SPLIT or COMBINED
"""

import argparse
import csv
import logging
import math
import os
import queue
import signal
import sys
import threading
import time
from dataclasses import dataclass, field, fields
from datetime import datetime, date
from pathlib import Path

from pyarrow_client import ArrowClient, ArrowStreams, DataMode


# =================================================================
# SECTION 1 — LOGGING
# =================================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("worker")


# =================================================================
# SECTION 2 — ARGUMENT PARSING
# Receives token list and layout mode from launcher.py
# =================================================================

def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Arrow Trade Worker V0.1")
    parser.add_argument(
        "--tokens",
        required=True,
        help="Comma-separated instrument token IDs",
    )
    parser.add_argument(
        "--layout",
        choices=["SPLIT", "COMBINED"],
        default="SPLIT",
        help="SPLIT = one CSV per instrument, COMBINED = single CSV",
    )
    return parser.parse_args()


# =================================================================
# SECTION 3 — CONFIGURATION
# =================================================================

OUTPUT_DIR = Path(".")
CSV_FLUSH_EVERY = 50
MAX_RECONNECT_DELAY = 60
STREAM_MODE = DataMode.FULL   # FULL gives OHLC + depth needed for Greeks

# Risk-free rate for Black-Scholes (use current 91-day T-bill rate)
RISK_FREE_RATE = 0.065

# In-memory cache: token → instrument metadata
# Populated by launcher via env or kept minimal here
token_registry: dict[int, dict] = {}

# Shared spot price cache: symbol → latest LTP
# Stage 2 reads this to get underlying price for options Greeks
spot_price_cache: dict[str, float] = {}
spot_price_lock = threading.Lock()

_STOP = object()   # poison pill for queue shutdown


# =================================================================
# SECTION 4 — TICK DATA SCHEMAS
# =================================================================

@dataclass
class RawTickRow:
    """One raw market tick — written by Stage 1."""
    received_at: str
    token: int
    symbol: str
    instrument_type: str
    ltp: float
    net_change: float
    open: float
    high: float
    low: float
    close: float
    volume: int
    avg_price: float

    @classmethod
    def headers(cls) -> list[str]:
        return [f.name for f in fields(cls)]

    def to_row(self) -> list:
        return [getattr(self, f.name) for f in fields(self)]


@dataclass
class GreeksRow:
    """Options tick enriched with IV and Greeks — written by Stage 2."""
    received_at: str
    token: int
    symbol: str
    ltp: float
    underlying_price: float
    strike: float
    expiry: str
    time_to_expiry_years: float
    implied_volatility: float | None
    delta: float | None
    gamma: float | None
    theta: float | None
    vega: float | None

    @classmethod
    def headers(cls) -> list[str]:
        return [f.name for f in fields(cls)]

    def to_row(self) -> list:
        return [getattr(self, f.name) for f in fields(self)]


# =================================================================
# SECTION 5 — CSV FILE PATH RESOLVER
# =================================================================

def resolve_csv_path(token: int, layout: str) -> Path:
    """
    Returns the correct CSV path for a given token.

    SPLIT mode:
      Equity  → RELIANCE_equity_20260710.csv
      CE/PE   → RELIANCE_CE_3100_F&O_20260710.csv
      FUT     → RELIANCE_FUT_20260710.csv

    COMBINED mode:
      All tokens → combined_20260710.csv
    """
    date_str = datetime.now().strftime("%Y%m%d")

    if layout == "COMBINED":
        return OUTPUT_DIR / f"combined_{date_str}.csv"

    info = token_registry.get(token, {})
    symbol = info.get("symbol", str(token))
    itype = info.get("type", "UNKNOWN")
    strike = info.get("strike", "")

    if itype == "EQUITY":
        filename = f"{symbol}_equity_{date_str}.csv"
    elif itype in ("CE", "PE"):
        strike_str = str(int(float(strike))) if strike else "0"
        filename = f"{symbol}_{itype}_{strike_str}_FnO_{date_str}.csv"
    elif itype == "FUT":
        filename = f"{symbol}_FUT_{date_str}.csv"
    else:
        filename = f"{symbol}_{itype}_{date_str}.csv"

    return OUTPUT_DIR / filename


# =================================================================
# SECTION 6 — STAGE 1: RAW CSV WRITER THREAD
# Drains the main network queue and writes raw ticks to disk.
# Copies option ticks to analytics_queue without doing any math.
# =================================================================

class Stage1Writer:
    def __init__(self, layout: str, analytics_queue: queue.Queue):
        self._layout = layout
        self._analytics_queue = analytics_queue
        self._raw_queue: queue.Queue = queue.Queue()
        self._batch: dict[str, list[RawTickRow]] = {}   # path → rows
        self._thread = threading.Thread(
            target=self._run,
            name="stage1-writer",
            daemon=True,
        )
        self._thread.start()
        log.info("Stage 1 (Raw Writer) started.")

    def enqueue(self, row: RawTickRow) -> None:
        """Called from the WebSocket callback. Never blocks."""
        self._raw_queue.put(row)

    def stop(self) -> None:
        self._raw_queue.put(_STOP)
        self._thread.join(timeout=10)
        log.info("Stage 1 stopped.")

    def _run(self) -> None:
        tick_count = 0
        while True:
            try:
                item = self._raw_queue.get(timeout=1.0)
            except queue.Empty:
                self._flush_all()
                continue

            if item is _STOP:
                self._flush_all()
                break

            # Route to correct CSV bucket
            path = resolve_csv_path(item.token, self._layout)
            path_str = str(path)
            if path_str not in self._batch:
                self._batch[path_str] = []
            self._batch[path_str].append(item)

            # Update spot price cache for equities so Stage 2 can read it
            info = token_registry.get(item.token, {})
            if info.get("type") == "EQUITY" and item.ltp:
                with spot_price_lock:
                    spot_price_cache[info.get("symbol", "")] = item.ltp

            # Forward options ticks to Stage 2 — no math here
            if info.get("type") in ("CE", "PE") and item.ltp:
                try:
                    self._analytics_queue.put_nowait(item)
                except queue.Full:
                    pass   # Drop analytics tick rather than slow the writer

            tick_count += 1
            if tick_count % CSV_FLUSH_EVERY == 0:
                self._flush_all()

            # Live console feedback
            symbol = info.get("symbol", str(item.token))
            itype = info.get("type", "")
            log.info("[%s %s] Price: %.2f", symbol, itype, item.ltp or 0)

    def _flush_all(self) -> None:
        for path_str, rows in self._batch.items():
            if not rows:
                continue
            path = Path(path_str)
            write_header = not path.exists()
            try:
                with open(path, "a", newline="") as fh:
                    writer = csv.writer(fh)
                    if write_header:
                        writer.writerow(RawTickRow.headers())
                    writer.writerows(r.to_row() for r in rows)
            except OSError as exc:
                log.error("[ERROR] Storage write failure: %s", exc)
        self._batch = {}


# =================================================================
# SECTION 7 — BLACK-SCHOLES ENGINE (Stage 2 math)
# Pure math — no I/O, no side effects.
# =================================================================

def _norm_cdf(x: float) -> float:
    """Standard normal CDF using math.erfc for accuracy."""
    return 0.5 * math.erfc(-x / math.sqrt(2))


def _norm_pdf(x: float) -> float:
    """Standard normal PDF."""
    return math.exp(-0.5 * x * x) / math.sqrt(2 * math.pi)


def black_scholes_price(
    spot: float,
    strike: float,
    time_to_expiry: float,
    sigma: float,
    rate: float,
    flag: str,   # "c" for call, "p" for put
) -> float:
    if time_to_expiry <= 0 or sigma <= 0:
        return max(0.0, (spot - strike) if flag == "c" else (strike - spot))
    d1 = (math.log(spot / strike) + (rate + 0.5 * sigma ** 2) * time_to_expiry) / (
        sigma * math.sqrt(time_to_expiry)
    )
    d2 = d1 - sigma * math.sqrt(time_to_expiry)
    if flag == "c":
        return spot * _norm_cdf(d1) - strike * math.exp(-rate * time_to_expiry) * _norm_cdf(d2)
    else:
        return strike * math.exp(-rate * time_to_expiry) * _norm_cdf(-d2) - spot * _norm_cdf(-d1)


def calc_vega(
    spot: float, strike: float, time_to_expiry: float, sigma: float, rate: float
) -> float:
    if time_to_expiry <= 0 or sigma <= 0:
        return 0.0
    d1 = (math.log(spot / strike) + (rate + 0.5 * sigma ** 2) * time_to_expiry) / (
        sigma * math.sqrt(time_to_expiry)
    )
    return spot * _norm_pdf(d1) * math.sqrt(time_to_expiry)


def calculate_iv(
    market_price: float,
    spot: float,
    strike: float,
    time_to_expiry: float,
    rate: float,
    flag: str,
    max_iterations: int = 100,
    tolerance: float = 1e-4,
) -> float | None:
    """
    Newton-Raphson IV solver with full convergence protection.
    Returns None if solver fails rather than crashing the thread.
    """
    if time_to_expiry <= 0 or market_price <= 0 or spot <= 0:
        return None

    sigma = 0.20   # initial guess: 20% volatility

    for _ in range(max_iterations):
        try:
            price = black_scholes_price(spot, strike, time_to_expiry, sigma, rate, flag)
            vega = calc_vega(spot, strike, time_to_expiry, sigma, rate)
            error = price - market_price

            if abs(error) < tolerance:
                return sigma

            # Guard: if Vega collapses to zero, stop before division by zero
            if abs(vega) < 1e-6:
                raise ValueError("Vega collapsed — deep OTM/ITM or near expiry.")

            sigma -= error / vega

            # Keep sigma in a sane range
            if sigma <= 0.001 or sigma > 20.0:
                return None

        except (ValueError, ZeroDivisionError, OverflowError, FloatingPointError):
            return None

    return None   # Did not converge within max_iterations


def calculate_greeks(
    spot: float,
    strike: float,
    time_to_expiry: float,
    sigma: float,
    rate: float,
    flag: str,
) -> dict:
    """
    Calculate Delta, Gamma, Theta, Vega given a known IV (sigma).
    Returns dict with None values on any math failure.
    """
    result = {"delta": None, "gamma": None, "theta": None, "vega": None}
    try:
        if time_to_expiry <= 0 or sigma <= 0:
            return result

        sqrt_t = math.sqrt(time_to_expiry)
        d1 = (math.log(spot / strike) + (rate + 0.5 * sigma ** 2) * time_to_expiry) / (
            sigma * sqrt_t
        )
        d2 = d1 - sigma * sqrt_t
        pdf_d1 = _norm_pdf(d1)
        exp_rt = math.exp(-rate * time_to_expiry)

        if flag == "c":
            result["delta"] = _norm_cdf(d1)
        else:
            result["delta"] = _norm_cdf(d1) - 1.0

        result["gamma"] = pdf_d1 / (spot * sigma * sqrt_t)
        result["vega"] = spot * pdf_d1 * sqrt_t / 100   # per 1% vol move

        # Theta (per calendar day)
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
# SECTION 8 — STAGE 2: QUANT ANALYTICS THREAD
# Waits on the analytics queue, calculates Greeks, writes to F&O CSV.
# Never blocks Stage 1.
# =================================================================

class Stage2Analytics:
    def __init__(self, layout: str):
        self._layout = layout
        self.analytics_queue: queue.Queue = queue.Queue(maxsize=1000)
        self._thread = threading.Thread(
            target=self._run,
            name="stage2-analytics",
            daemon=True,
        )
        self._thread.start()
        log.info("Stage 2 (Quant Analytics) started.")

    def stop(self) -> None:
        self.analytics_queue.put(_STOP)
        self._thread.join(timeout=10)
        log.info("Stage 2 stopped.")

    def _run(self) -> None:
        while True:
            try:
                item = self.analytics_queue.get(timeout=1.0)
            except queue.Empty:
                continue

            if item is _STOP:
                break

            self._process(item)

    def _process(self, raw: RawTickRow) -> None:
        info = token_registry.get(raw.token, {})
        flag = "c" if info.get("type") == "CE" else "p"
        symbol = info.get("symbol", "")
        strike = float(info.get("strike") or 0)
        expiry_str = info.get("expiry", "")

        # Get underlying spot price from shared cache
        with spot_price_lock:
            spot = spot_price_cache.get(symbol)

        if not spot or not strike:
            return   # Can't calculate without spot price or strike

        # Time to expiry in years
        try:
            expiry_date = datetime.strptime(expiry_str, "%Y-%m-%d").date()
            tte = max((expiry_date - date.today()).days / 365.0, 0.0)
        except (ValueError, TypeError):
            tte = 0.0

        if tte <= 0:
            return   # Expired contract

        ltp = raw.ltp or 0.0

        # Solve IV
        iv = calculate_iv(ltp, spot, strike, tte, RISK_FREE_RATE, flag)

        # Calculate Greeks only if IV was found
        greeks = {"delta": None, "gamma": None, "theta": None, "vega": None}
        if iv is not None:
            greeks = calculate_greeks(spot, strike, tte, iv, RISK_FREE_RATE, flag)

        row = GreeksRow(
            received_at=raw.received_at,
            token=raw.token,
            symbol=f"{symbol}_{info.get('type', '')}_{int(strike)}",
            ltp=ltp,
            underlying_price=spot,
            strike=strike,
            expiry=expiry_str,
            time_to_expiry_years=round(tte, 6),
            implied_volatility=round(iv, 6) if iv else None,
            delta=round(greeks["delta"], 6) if greeks["delta"] is not None else None,
            gamma=round(greeks["gamma"], 6) if greeks["gamma"] is not None else None,
            theta=round(greeks["theta"], 6) if greeks["theta"] is not None else None,
            vega=round(greeks["vega"], 6) if greeks["vega"] is not None else None,
        )

        # Resolve output path — options go to their F&O file
        path = resolve_csv_path(raw.token, self._layout)
        write_header = not path.exists()

        try:
            with open(path, "a", newline="") as fh:
                writer = csv.writer(fh)
                if write_header:
                    writer.writerow(GreeksRow.headers())
                writer.writerow(row.to_row())
        except OSError as exc:
            log.error("[ERROR] Storage write failure (Greeks): %s", exc)

        if iv:
            log.info(
                "[%s] IV: %.2f%% | Delta: %.4f | Gamma: %.4f | Theta: %.4f | Vega: %.4f",
                row.symbol,
                (iv or 0) * 100,
                greeks.get("delta") or 0,
                greeks.get("gamma") or 0,
                greeks.get("theta") or 0,
                greeks.get("vega") or 0,
            )


# =================================================================
# SECTION 9 — TICK PARSER
# Converts raw SDK tick object → RawTickRow
# =================================================================

def parse_tick(tick) -> RawTickRow:
    info = token_registry.get(getattr(tick, "token", 0), {})
    return RawTickRow(
        received_at=datetime.now().isoformat(timespec="microseconds"),
        token=getattr(tick, "token", None),
        symbol=info.get("symbol", str(getattr(tick, "token", ""))),
        instrument_type=info.get("type", "UNKNOWN"),
        ltp=getattr(tick, "ltp", None),
        net_change=getattr(tick, "net_change", None),
        open=getattr(tick, "open", None),
        high=getattr(tick, "high", None),
        low=getattr(tick, "low", None),
        close=getattr(tick, "close", None),
        volume=getattr(tick, "volume", None),
        avg_price=getattr(tick, "avg_price", None),
    )


# =================================================================
# SECTION 10 — AUTHENTICATION
# Credentials come from inherited environment variables
# =================================================================

def authenticate() -> ArrowClient:
    log.info("Logging into broker account...")
    client = ArrowClient(app_id=os.environ["ARROW_APP_ID"])
    client.auto_login(
        user_id=os.environ["ARROW_USER_ID"],
        password=os.environ["ARROW_PASSWORD"],
        api_secret=os.environ["ARROW_APP_SECRET"],
        totp_secret=os.environ["ARROW_TOTP_SECRET"],
    )
    user = client.get_user_details()
    log.info("Logged in as: %s", user.get("name", "Unknown"))
    return client


# =================================================================
# SECTION 11 — WEBSOCKET STREAM
# =================================================================

_reconnect_count = 0


def build_stream(
    client: ArrowClient,
    tokens: list[int],
    stage1: Stage1Writer,
) -> ArrowStreams:
    global _reconnect_count

    streams = ArrowStreams(
        appID=client.app_id,
        token=client.get_token(),
        debug=False,
    )

    def on_tick(tick) -> None:
        try:
            stage1.enqueue(parse_tick(tick))
        except Exception as exc:
            log.warning("Tick parse error: %s", exc)

    def on_connect() -> None:
        global _reconnect_count
        _reconnect_count = 0
        log.info("Stream connected. Subscribed to %d assets. Recording data...", len(tokens))
        streams.subscribe_market_data(STREAM_MODE, tokens)

    def on_disconnect() -> None:
        global _reconnect_count
        _reconnect_count += 1
        delay = min(2 ** _reconnect_count, MAX_RECONNECT_DELAY)
        log.warning(
            "[WARN] Stream connection lost. Retrying in %d seconds... (attempt #%d)",
            delay, _reconnect_count,
        )

    def on_error(err) -> None:
        log.error("Stream error: %s", err)

    streams.data_stream.on_ticks      = on_tick
    streams.data_stream.on_connect    = on_connect
    streams.data_stream.on_disconnect = on_disconnect
    streams.data_stream.on_error      = on_error

    return streams


# =================================================================
# SECTION 12 — GRACEFUL SHUTDOWN
# =================================================================

def register_shutdown(
    streams: ArrowStreams,
    stage1: Stage1Writer,
    stage2: Stage2Analytics,
) -> None:
    def _handler(signum, frame):
        log.info("Shutdown signal received. Flushing and closing...")
        try:
            streams.disconnect_all()
        except Exception:
            pass
        stage1.stop()
        stage2.stop()
        log.info("Worker shut down cleanly.")
        sys.exit(0)

    signal.signal(signal.SIGINT,  _handler)
    signal.signal(signal.SIGTERM, _handler)


# =================================================================
# SECTION 13 — MAIN
# =================================================================

def main() -> None:
    args = parse_args()

    # Parse token list from CLI argument
    try:
        tokens = [int(t.strip()) for t in args.tokens.split(",") if t.strip()]
    except ValueError:
        log.error("Invalid token list: %s", args.tokens)
        sys.exit(1)

    if not tokens:
        log.error("No tokens provided.")
        sys.exit(1)

    print("=" * 60)
    print(f"      DATA TRACKER RUNNING  [PID: {os.getpid()}]")
    print("=" * 60)
    log.info("Tokens: %s | Layout: %s", tokens, args.layout)

    # Validate credentials
    required = ["ARROW_APP_ID", "ARROW_USER_ID", "ARROW_PASSWORD",
                "ARROW_APP_SECRET", "ARROW_TOTP_SECRET"]
    missing = [k for k in required if not os.environ.get(k)]
    if missing:
        log.error("Missing credentials: %s", ", ".join(missing))
        sys.exit(1)

    # Populate token registry from environment if launcher passed metadata,
    # otherwise use minimal defaults so CSV naming still works
    # (Launcher can extend this by encoding metadata in env vars if needed)
    for token in tokens:
        if token not in token_registry:
            token_registry[token] = {
                "token": token,
                "type": "EQUITY",
                "symbol": str(token),
                "strike": "",
                "expiry": "",
                "display": str(token),
            }

    # Also parse richer metadata if launcher encoded it
    # Format: ARROW_TOKEN_{token}_META=SYMBOL|TYPE|STRIKE|EXPIRY
    for token in tokens:
        meta_key = f"ARROW_TOKEN_{token}_META"
        meta_val = os.environ.get(meta_key, "")
        if meta_val:
            parts = meta_val.split("|")
            if len(parts) >= 4:
                token_registry[token] = {
                    "token": token,
                    "symbol": parts[0],
                    "type": parts[1],
                    "strike": parts[2],
                    "expiry": parts[3],
                    "display": f"{parts[0]} {parts[1]} {parts[2]} {parts[3]}".strip(),
                }

    # Start Stage 2 first so Stage 1 has a queue to hand off to
    stage2 = Stage2Analytics(layout=args.layout)

    # Start Stage 1 with reference to Stage 2's analytics queue
    stage1 = Stage1Writer(layout=args.layout, analytics_queue=stage2.analytics_queue)

    # Authenticate
    client = authenticate()

    # Build and connect WebSocket stream
    streams = build_stream(client, tokens, stage1)

    # Register shutdown handlers
    register_shutdown(streams, stage1, stage2)

    log.info("Starting data queue threads... Done.")
    log.info("Connecting to market data stream...")
    streams.connect_all()

    # Keep process alive — SDK manages reconnects internally
    while True:
        time.sleep(1)


if __name__ == "__main__":
    main()