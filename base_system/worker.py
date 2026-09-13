"""
MARKET DATA RECORDER — V2.1 — Base System (In-Process Queue Architecture)
base_system/worker.py — Multi-Threaded Data Collection Worker

V2.0 Updates:
-------------
- Unified Price Conversion: All tick prices (LTP, OHLC) are divided by 100 
  instantly upon arrival in `parse_tick` to normalize everything to rupees.
- File Path Separation: Raw Stage 1 equity files and Stage 2 Options 
  Analytics files write to completely separate CSVs to prevent schema corruption.
- Spot Cache Resiliency: Explicit warnings implemented if an underlying equity 
  token is missing from the active batch.
- Stage 2 Batching: Options Greeks calculation now batches writes (flush every 50) 
  to match Stage 1 and reduce I/O bottlenecking.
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
import time as _time
from dataclasses import dataclass, fields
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
# =================================================================

def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Arrow Trade Worker V2.1")
    parser.add_argument("--tokens", required=True)
    parser.add_argument("--layout", choices=["SPLIT", "COMBINED"], default="SPLIT")
    return parser.parse_args()


# =================================================================
# SECTION 3 — CONSTANTS & SHARED STATE
# =================================================================

OUTPUT_DIR         = Path(".")
CSV_FLUSH_EVERY    = 50
MAX_RECONNECT_DELAY = 60
STREAM_MODE        = DataMode.FULL
RISK_FREE_RATE     = 0.065

# Token → instrument metadata (populated at startup from env vars)
token_registry: dict[int, dict] = {}

# Underlying symbol → latest spot price IN RUPEES (updated by Stage 1)
spot_price_cache: dict[str, float] = {}
spot_price_lock  = threading.Lock()

_STOP = object()   # poison pill for clean thread shutdown


# =================================================================
# SECTION 4 — DATA SCHEMAS
# =================================================================

@dataclass
class RawTickRow:
    """One raw market tick — written to disk by Stage 1."""
    received_at:     str
    token:           int
    symbol:          str
    instrument_type: str
    ltp:             float
    net_change:      float
    open:            float
    high:            float
    low:             float
    close:           float
    volume:          int
    avg_price:       float
    t1_arrival:      float = 0.0
    t2_write:        float = 0.0

    @classmethod
    def headers(cls) -> list[str]:
        return [f.name for f in fields(cls)]

    def to_row(self) -> list:
        return [getattr(self, f.name) for f in fields(self)]


@dataclass
class GreeksRow:
    """Options tick enriched with IV and Greeks — written by Stage 2."""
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
# SECTION 5 — CSV PATH RESOLVER
#
# FIX 1: Stage 1 and Stage 2 now write to SEPARATE files.
#
# Stage 1 raw output:
#   RELIANCE_equity_20260713.csv
#   RELIANCE_PE_1310_FnO_20260713.csv
#
# Stage 2 analytics output (is_analytics=True adds _analytics suffix):
#   RELIANCE_PE_1310_FnO_analytics_20260713.csv
#
# This eliminates the header collision where Stage 1 wrote 12-column
# raw headers and Stage 2 tried to append 13-column Greeks data to
# the same file, corrupting the CSV structure entirely.
# =================================================================

def resolve_csv_path(token: int, layout: str, is_analytics: bool = False) -> Path:
    date_str   = datetime.now().strftime("%Y%m%d")
    sys_name = os.environ.get("SYSTEM_NAME")
    system_prefix = f"_{sys_name}" if sys_name else "" 
    analytics  = "_analytics" if is_analytics else ""

    if layout == "COMBINED":
        suffix = "_analytics" if is_analytics else ""
        return OUTPUT_DIR / f"combined{suffix}{system_prefix}_{date_str}.csv"

    info   = token_registry.get(token, {})
    symbol = info.get("symbol", str(token))
    itype  = info.get("type",   "UNKNOWN")
    strike = info.get("strike", "")

    if itype == "EQUITY":
        filename = f"{symbol}_equity{system_prefix}_{date_str}.csv"

    elif itype in ("CE", "PE"):
        try:
            strike_int = str(int(float(strike)))
        except (ValueError, TypeError):
            strike_int = "0"
        filename = f"{symbol}_{itype}_{strike_int}_FnO{analytics}{system_prefix}_{date_str}.csv"

    elif itype == "FUT":
        filename = f"{symbol}_FUT{analytics}{system_prefix}_{date_str}.csv"

    else:
        filename = f"{symbol}_{itype}{analytics}{system_prefix}_{date_str}.csv"

    return OUTPUT_DIR / filename


# =================================================================
# SECTION 6 — STAGE 1: RAW CSV WRITER THREAD
#
# Drains the WebSocket queue instantly and writes raw ticks to disk
# in batches. For options ticks it also:
#   - Updates the spot price cache (for equities only, in rupees)
#   - Forwards a copy to the analytics queue for Stage 2
#
# The hot path (enqueue) is O(1) and never blocks.
# =================================================================

class Stage1Writer:
    def __init__(self, layout: str, analytics_queue: queue.Queue):
        self._layout          = layout
        self._analytics_queue = analytics_queue
        self._raw_queue: queue.Queue = queue.Queue()
        # batch dict: csv_path_str → list of RawTickRow
        self._batch: dict[str, list[RawTickRow]] = {}
        self._tick_count = 0
        self._thread = threading.Thread(
            target=self._run,
            name="stage1-writer",
            daemon=True,
        )
        self._thread.start()
        log.info("Stage 1 (Raw Writer) started.")

    def enqueue(self, row: RawTickRow) -> None:
        """Called from WebSocket callback. Never blocks."""
        self._raw_queue.put(row)

    def stop(self) -> None:
        self._raw_queue.put(_STOP)
        self._thread.join(timeout=10)
        log.info("Stage 1 stopped.")

    def _run(self) -> None:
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
            path_str = str(resolve_csv_path(item.token, self._layout, is_analytics=False))
            self._batch.setdefault(path_str, []).append(item)

            # FIX 3: Update spot cache in RUPEES (divide paise by 100)
            info = token_registry.get(item.token, {})
            if info.get("type") == "EQUITY" and item.ltp:
                with spot_price_lock:
                    spot_price_cache[info.get("symbol", "")] = item.ltp

            # Forward options ticks to Stage 2 — no math here
            if info.get("type") in ("CE", "PE") and item.ltp:
                try:
                    self._analytics_queue.put_nowait(item)
                except queue.Full:
                    pass   # drop analytics tick rather than slow down the writer

            self._tick_count += 1
            if self._tick_count % CSV_FLUSH_EVERY == 0:
                self._flush_all()

            # Console feedback
            symbol = info.get("symbol", str(item.token))
            itype  = info.get("type", "")
            log.info("[%s %s] ₹%.2f", symbol, itype, item.ltp or 0)

    def _flush_all(self) -> None:
        for path_str, rows in self._batch.items():
            if not rows:
                continue
            path = Path(path_str)
            write_header = not path.exists()
            
            # INJECT T2 WRITE TELEMETRY
            if os.environ.get("BENCHMARK_MODE") == "1":
                now = time.time()
                for r in rows:
                    r.t1_arrival = r.t1_arrival or now
                    r.t2_write = now
        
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
# SECTION 7 — BLACK-SCHOLES ENGINE
#
# All inputs must be in RUPEES (not paise) before calling these.
# FIX 3 ensures that by the time we reach this section,
# spot and ltp have been divided by 100.
# =================================================================

def _norm_cdf(x: float) -> float:
    return 0.5 * math.erfc(-x / math.sqrt(2))


def _norm_pdf(x: float) -> float:
    return math.exp(-0.5 * x * x) / math.sqrt(2 * math.pi)


def _bs_price(S: float, K: float, T: float, sigma: float, r: float, flag: str) -> float:
    if T <= 0 or sigma <= 0:
        return max(0.0, (S - K) if flag == "c" else (K - S))
    d1 = (math.log(S / K) + (r + 0.5 * sigma ** 2) * T) / (sigma * math.sqrt(T))
    d2 = d1 - sigma * math.sqrt(T)
    if flag == "c":
        return S * _norm_cdf(d1) - K * math.exp(-r * T) * _norm_cdf(d2)
    return K * math.exp(-r * T) * _norm_cdf(-d2) - S * _norm_cdf(-d1)


def _bs_vega(S: float, K: float, T: float, sigma: float, r: float) -> float:
    if T <= 0 or sigma <= 0:
        return 0.0
    d1 = (math.log(S / K) + (r + 0.5 * sigma ** 2) * T) / (sigma * math.sqrt(T))
    return S * _norm_pdf(d1) * math.sqrt(T)


def calculate_iv(
    market_price: float,   # option LTP in RUPEES
    spot: float,           # underlying price in RUPEES
    strike: float,         # strike in RUPEES
    tte: float,            # time to expiry in years
    rate: float,
    flag: str,             # "c" or "p"
    max_iter: int = 100,
    tol: float = 1e-4,
) -> float | None:
    """
    Newton-Raphson IV solver with full convergence protection.
    Returns None on any failure — never crashes the thread.
    """
    if tte <= 0 or market_price <= 0 or spot <= 0 or strike <= 0:
        return None

    sigma = 0.20   # starting guess: 20% annualised volatility

    for _ in range(max_iter):
        try:
            price = _bs_price(spot, strike, tte, sigma, rate, flag)
            vega  = _bs_vega(spot, strike, tte, sigma, rate)
            error = price - market_price

            if abs(error) < tol:
                return sigma

            if abs(vega) < 1e-6:
                raise ValueError("Vega collapsed — deep OTM/ITM or near expiry.")

            sigma -= error / vega

            if not (0.001 < sigma < 20.0):
                return None

        except (ValueError, ZeroDivisionError, OverflowError, FloatingPointError):
            return None

    return None


def calculate_greeks(
    spot: float, strike: float, tte: float, sigma: float, rate: float, flag: str
) -> dict:
    """Returns Delta, Gamma, Theta, Vega. All inputs must be in rupees."""
    result = {"delta": None, "gamma": None, "theta": None, "vega": None}
    try:
        if tte <= 0 or sigma <= 0:
            return result
        sqrt_t = math.sqrt(tte)
        d1 = (math.log(spot / strike) + (rate + 0.5 * sigma ** 2) * tte) / (sigma * sqrt_t)
        d2 = d1 - sigma * sqrt_t
        pdf_d1 = _norm_pdf(d1)
        exp_rt = math.exp(-rate * tte)

        result["delta"] = _norm_cdf(d1) if flag == "c" else _norm_cdf(d1) - 1.0
        result["gamma"] = pdf_d1 / (spot * sigma * sqrt_t)
        result["vega"]  = spot * pdf_d1 * sqrt_t / 100   # per 1% vol move

        theta_base = -(spot * pdf_d1 * sigma) / (2 * sqrt_t)
        if flag == "c":
            theta_base -= rate * strike * exp_rt * _norm_cdf(d2)
        else:
            theta_base += rate * strike * exp_rt * _norm_cdf(-d2)
        result["theta"] = theta_base / 365   # per calendar day

    except (ValueError, ZeroDivisionError, OverflowError, FloatingPointError):
        pass

    return result


# =================================================================
# SECTION 8 — STAGE 2: QUANT ANALYTICS THREAD
#
# FIX 2: Explicit log warning when spot price is missing.
# FIX 3: Divides option LTP and spot by 100 before Black-Scholes.
#        Strike from instruments.csv is already in rupees — no change.
# FIX 4: Batches Greeks rows and flushes every CSV_FLUSH_EVERY rows,
#        instead of opening the file on every single tick.
# =================================================================

class Stage2Analytics:
    def __init__(self, layout: str):
        self._layout         = layout
        self.analytics_queue: queue.Queue = queue.Queue(maxsize=2000)
        # FIX 4: batch dict mirrors Stage 1 pattern
        self._batch: dict[str, list[GreeksRow]] = {}
        self._row_count = 0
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
                # Periodic flush even with no new ticks
                self._flush_all()
                continue

            if item is _STOP:
                self._flush_all()
                break

            row = self._compute(item)
            if row is None:
                continue

            # FIX 1: analytics file is separate from raw file
            path_str = str(resolve_csv_path(item.token, self._layout, is_analytics=True))
            self._batch.setdefault(path_str, []).append(row)

            self._row_count += 1
            if self._row_count % CSV_FLUSH_EVERY == 0:
                self._flush_all()

    def _compute(self, raw: RawTickRow) -> GreeksRow | None:
        info   = token_registry.get(raw.token, {})
        flag   = "c" if info.get("type") == "CE" else "p"
        symbol = info.get("symbol", "")
        strike_str = info.get("strike", "")
        expiry_str = info.get("expiry", "")

        # FIX 2: Explicit warning when equity not in this batch
        with spot_price_lock:
            spot_rupees = spot_price_cache.get(symbol)

        if spot_rupees is None:
            log.warning(
                "Skipping calculation: Spot price for %s not found in this "
                "process cache. Add the %s equity token to this tracking batch.",
                symbol, symbol,
            )
            return None

        # Strike is already in rupees from instruments.csv
        try:
            strike_rupees = float(strike_str)
        except (ValueError, TypeError):
            return None

        if strike_rupees <= 0:
            return None

        # FIX 3: Option LTP arrives in paise — convert to rupees for B-S
        ltp_rupees = raw.ltp or 0.0

        # Time to expiry in years
        try:
            expiry_date = datetime.strptime(expiry_str, "%d-%b-%Y").date()
            tte = max((expiry_date - date.today()).days / 365.0, 0.0)
        except (ValueError, TypeError):
            log.warning("Cannot parse expiry date '%s' for token %d", expiry_str, raw.token)
            return None

        if tte <= 0:
            return None

        # Solve IV
        iv = calculate_iv(ltp_rupees, spot_rupees, strike_rupees, tte, RISK_FREE_RATE, flag)

        # Calculate Greeks only if IV converged
        greeks = {"delta": None, "gamma": None, "theta": None, "vega": None}
        if iv is not None:
            greeks = calculate_greeks(spot_rupees, strike_rupees, tte, iv, RISK_FREE_RATE, flag)

        # Round for clean CSV output
        def r6(v):
            return round(v, 6) if v is not None else None

        row = GreeksRow(
            received_at=raw.received_at,
            t1_arrival=raw.t1_arrival,
            token=raw.token,
            symbol=f"{symbol}_{info.get('type', '')}_{int(strike_rupees)}",
            ltp_rupees=round(ltp_rupees, 2),
            underlying_rupees=round(spot_rupees, 2),
            strike_rupees=strike_rupees,
            expiry=expiry_str,
            time_to_expiry_years=round(tte, 6),
            implied_volatility=r6(iv),
            delta=r6(greeks["delta"]),
            gamma=r6(greeks["gamma"]),
            theta=r6(greeks["theta"]),
            vega=r6(greeks["vega"]),
            open=round(raw.open, 2) if raw.open is not None else None,
            high=round(raw.high, 2) if raw.high is not None else None,
            low=round(raw.low, 2) if raw.low is not None else None,
            close=round(raw.close, 2) if raw.close is not None else None,
            avg_price=round(raw.avg_price, 2) if raw.avg_price is not None else None,
        )



        if iv:
            log.info(
                "[%s] IV: %.2f%% | Δ: %.4f | Γ: %.5f | Θ: %.4f | V: %.4f",
                row.symbol, (iv * 100),
                greeks["delta"] or 0, greeks["gamma"] or 0,
                greeks["theta"] or 0, greeks["vega"] or 0,
            )

        return row

    def _flush_all(self) -> None:
        for path_str, rows in self._batch.items():
            if not rows:
                continue
            path = Path(path_str)
            write_header = not path.exists()
            
            # INJECT T2 WRITE TELEMETRY
            if os.environ.get("BENCHMARK_MODE") == "1":
                now = time.time()
                for r in rows:
                    r.t1_arrival = r.t1_arrival or now
                    r.t2_write = now
           
            try:
                with open(path, "a", newline="") as fh:
                    writer = csv.writer(fh)
                    if write_header:
                        writer.writerow(GreeksRow.headers())
                    writer.writerows(r.to_row() for r in rows)
            except OSError as exc:
                log.error("[ERROR] Storage write failure (Greeks): %s", exc)
        self._batch = {}


# =================================================================
# SECTION 9 — TICK PARSER
# Converts raw SDK tick → RawTickRow.
# Prices are stored AS RECEIVED (paise). Conversion happens in
# Stage 1 (for spot cache) and Stage 2 (for Black-Scholes).
# =================================================================

def parse_tick(tick) -> RawTickRow:
    info = token_registry.get(getattr(tick, "token", 0), {})
    return RawTickRow(
        received_at=datetime.now().isoformat(timespec="microseconds"),
        t1_arrival=time.time() if os.environ.get("BENCHMARK_MODE") == "1" else 0.0,
        token=getattr(tick, "token", None),
        symbol=info.get("symbol", str(getattr(tick, "token", ""))),
        instrument_type=info.get("type", "UNKNOWN"),
        ltp=round((getattr(tick, "ltp",        None) or 0) / 100.0, 2) or None,
        net_change=round((getattr(tick, "net_change", None) or 0) / 100.0, 4) or None,
        open=round((getattr(tick, "open",       None) or 0) / 100.0, 2) or None,
        high=round((getattr(tick, "high",       None) or 0) / 100.0, 2) or None,
        low=round((getattr(tick, "low",         None) or 0) / 100.0, 2) or None,
        close=round((getattr(tick, "close",     None) or 0) / 100.0, 2) or None,
        volume=getattr(tick, "volume", None),
        avg_price=round((getattr(tick, "avg_price", None) or 0) / 100.0, 2) or None,
    )


# =================================================================
# SECTION 10 — AUTHENTICATION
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
        log.info(
            "Stream connected. Subscribed to %d assets. Recording data...",
            len(tokens),
        )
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
        log.info("Shutdown received — flushing and closing...")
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

    # Validate credentials inherited from launcher
    required = ["ARROW_APP_ID", "ARROW_USER_ID", "ARROW_PASSWORD",
                "ARROW_APP_SECRET", "ARROW_TOTP_SECRET"]
    missing = [k for k in required if not os.environ.get(k)]
    if missing:
        log.error("Missing credentials: %s", ", ".join(missing))
        sys.exit(1)

    # Build token registry from env vars set by launcher.py
    # Format: ARROW_TOKEN_{token}_META=SYMBOL|TYPE|STRIKE|EXPIRY
    for token in tokens:
        token_registry[token] = {
            "token":   token,
            "type":    "EQUITY",
            "symbol":  str(token),
            "strike":  "",
            "expiry":  "",
            "display": str(token),
        }
        meta_val = os.environ.get(f"ARROW_TOKEN_{token}_META", "")
        if meta_val:
            parts = meta_val.split("|")
            if len(parts) >= 4:
                token_registry[token] = {
                    "token":   token,
                    "symbol":  parts[0],
                    "type":    parts[1],
                    "strike":  parts[2],
                    "expiry":  parts[3],
                    "display": f"{parts[0]} {parts[1]} {parts[2]} {parts[3]}".strip(),
                }

    log.info("Token registry loaded: %d instruments", len(token_registry))
    for t, info in token_registry.items():
        log.info("  %d → %s (%s)", t, info["symbol"], info["type"])

    # Start Stage 2 first so Stage 1 has an analytics queue to hand off to
    stage2 = Stage2Analytics(layout=args.layout)

    # Start Stage 1 with reference to Stage 2's queue
    stage1 = Stage1Writer(layout=args.layout, analytics_queue=stage2.analytics_queue)

    # Authenticate (credentials inherited from launcher via env)
    client = authenticate()

    # Build WebSocket stream
    streams = build_stream(client, tokens, stage1)

    # Register Ctrl-C / SIGTERM handler
    register_shutdown(streams, stage1, stage2)

    log.info("Connecting to market data stream...")
    streams.connect_all()

    # Keep main thread alive — SDK manages reconnects internally
    while True:
        time.sleep(1)


if __name__ == "__main__":
    main()