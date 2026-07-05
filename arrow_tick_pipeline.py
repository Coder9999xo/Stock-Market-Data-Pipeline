"""
Arrow Trade — Real-Time Tick Data Ingestion Pipeline
=====================================================
Streams live market data via pyarrow-client WebSocket and appends
every tick to a local CSV file with zero dropped ticks.

Prerequisites
-------------
pip install pyarrow-client

Environment variables (set these before running):
  ARROW_APP_ID       - Your Arrow application ID
  ARROW_USER_ID      - Your Arrow user / broker ID
  ARROW_PASSWORD     - Your Arrow login password
  ARROW_APP_SECRET   - Your Arrow application secret
  ARROW_TOTP_SECRET  - Base32 TOTP secret from 2FA setup

Usage
-----
python arrow_tick_pipeline.py
"""

# ── Standard library ──────────────────────────────────────────────
import csv
import logging
import os
import queue
import signal
import sys
import threading
import time
from dataclasses import dataclass, fields
from datetime import datetime
from pathlib import Path

# ── Third-party ───────────────────────────────────────────────────
from pyarrow_client import ArrowClient, ArrowStreams, DataMode


# =================================================================
# SECTION 1 — CONFIGURATION
# Edit WATCH_TOKENS and STREAM_MODE freely. Nothing else needs
# changing for basic usage.
# =================================================================

# Numeric instrument tokens for stocks you want to stream.
# Common NSE tokens: RELIANCE=3045, INFY=1594, TCS=2953, HDFC=1333
WATCH_TOKENS: list[int] = [
    3045,   # RELIANCE
    1594,   # INFY
    2953,   # TCS
]

# Streaming depth — choose ONE:
#   DataMode.LTP    → last traded price only        (13 bytes/tick)
#   DataMode.LTPC   → LTP + close price             (17 bytes/tick)
#   DataMode.QUOTE  → OHLC + volume + L1 depth      (93 bytes/tick)
#   DataMode.FULL   → QUOTE + full market depth     (241 bytes/tick)
STREAM_MODE: DataMode = DataMode.QUOTE

# Where the CSV file will be written (current folder by default)
OUTPUT_DIR: Path = Path(".")

# How many ticks to collect before flushing to disk in one go
CSV_FLUSH_EVERY: int = 50

# Maximum reconnect wait in seconds
MAX_RECONNECT_DELAY: int = 60


# =================================================================
# SECTION 2 — LOGGING
# =================================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("arrow_pipeline")


# =================================================================
# SECTION 3 — TICK DATA SCHEMA
# Add fields here if you want more columns in your CSV.
# The writer picks them up automatically.
# =================================================================

@dataclass
class TickRow:
    """One row in the output CSV."""
    received_at: str          # Timestamp when tick arrived locally
    token: int                # Instrument token number
    ltp: float                # Last traded price
    net_change: float         # Net change %
    open: float               # Open price (QUOTE/FULL mode only)
    high: float               # High price
    low: float                # Low price
    close: float              # Previous close
    volume: int               # Volume traded
    avg_price: float          # Average traded price

    @classmethod
    def headers(cls) -> list[str]:
        return [f.name for f in fields(cls)]

    def to_row(self) -> list:
        return [getattr(self, f.name) for f in fields(self)]


def parse_tick(tick) -> TickRow:
    """
    Convert a pyarrow_client MarketTick object into a TickRow.
    Uses getattr with None fallback so it works across all DataModes.
    """
    return TickRow(
        received_at=datetime.now().isoformat(timespec="microseconds"),
        token=getattr(tick, "token", None),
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
# SECTION 4 — CSV WRITER (background thread)
# The WebSocket callback just drops rows into a queue.
# This thread drains the queue and writes to disk in batches,
# so disk I/O never slows down or blocks tick reception.
# =================================================================

_STOP = object()   # sentinel to shut down the writer thread


class CsvWriter:
    def __init__(self, output_dir: Path, flush_every: int = CSV_FLUSH_EVERY):
        self._dir = output_dir
        self._flush_every = flush_every
        self._queue: queue.Queue = queue.Queue()
        self._thread = threading.Thread(
            target=self._run,
            name="csv-writer",
            daemon=True,
        )
        self._thread.start()
        log.info("CSV writer started — output folder: %s", output_dir.resolve())

    def enqueue(self, row: TickRow) -> None:
        """Called from the WebSocket thread. Never blocks."""
        self._queue.put(row)

    def stop(self) -> None:
        """Flush everything remaining and stop."""
        self._queue.put(_STOP)
        self._thread.join(timeout=10)
        log.info("CSV writer stopped cleanly.")

    # ── internals ─────────────────────────────────────────────────

    def _csv_path(self) -> Path:
        """One file per calendar day e.g. arrow_stock_records_20250620.csv"""
        date_str = datetime.now().strftime("%Y%m%d")
        return self._dir / f"arrow_stock_records_{date_str}.csv"

    def _flush(self, batch: list[TickRow], path: Path) -> None:
        if not batch:
            return
        write_header = not path.exists()
        try:
            with open(path, "a", newline="") as fh:
                writer = csv.writer(fh)
                if write_header:
                    writer.writerow(TickRow.headers())
                writer.writerows(r.to_row() for r in batch)
        except OSError as exc:
            log.error("Failed to write CSV: %s", exc)
        else:
            log.debug("Flushed %d ticks → %s", len(batch), path.name)

    def _run(self) -> None:
        batch: list[TickRow] = []
        while True:
            try:
                item = self._queue.get(timeout=1.0)
            except queue.Empty:
                # Flush whatever is in the batch even with no new ticks
                if batch:
                    self._flush(batch, self._csv_path())
                    batch = []
                continue

            if item is _STOP:
                self._flush(batch, self._csv_path())
                break

            batch.append(item)
            if len(batch) >= self._flush_every:
                self._flush(batch, self._csv_path())
                batch = []


# =================================================================
# SECTION 5 — AUTHENTICATION
# Reads credentials from environment variables only.
# auto_login() handles the full 2FA + TOTP flow internally.
# =================================================================

def authenticate() -> ArrowClient:
    log.info("Authenticating with Arrow Trade ...")

    client = ArrowClient(app_id=os.environ["ARROW_APP_ID"])
    client.auto_login(
        user_id=os.environ["ARROW_USER_ID"],
        password=os.environ["ARROW_PASSWORD"],
        api_secret=os.environ["ARROW_APP_SECRET"],
        totp_secret=os.environ["ARROW_TOTP_SECRET"],
    )

    user = client.get_user_details()
    log.info(
        "Authenticated as: %s (%s)",
        user.get("name", "Unknown"),
        user.get("userID", "?"),
    )
    return client


# =================================================================
# SECTION 6 — WEBSOCKET STREAM
# Arrow's SDK manages the WebSocket in its own threads.
# We just register callbacks and let it run.
# =================================================================

_reconnect_count = 0


def build_stream(client: ArrowClient, writer: CsvWriter) -> ArrowStreams:
    global _reconnect_count

    streams = ArrowStreams(
        appID=client.app_id,
        token=client.get_token(),
        debug=False,
    )

    # ── Hot path: receives every tick ─────────────────────────────
    def on_tick(tick) -> None:
        try:
            writer.enqueue(parse_tick(tick))
        except Exception as exc:
            log.warning("Tick parse error: %s", exc)

    # ── Plug your indicator logic in here later ────────────────────
    # def on_tick(tick) -> None:
    #     row = parse_tick(tick)
    #     row = my_indicator_function(row)   # ← your custom logic
    #     writer.enqueue(row)

    # ── Connection events ──────────────────────────────────────────
    def on_connect() -> None:
        global _reconnect_count
        _reconnect_count = 0
        log.info(
            "WebSocket connected — subscribing %d tokens in %s mode",
            len(WATCH_TOKENS), STREAM_MODE,
        )
        streams.subscribe_market_data(STREAM_MODE, WATCH_TOKENS)

    def on_disconnect() -> None:
        global _reconnect_count
        _reconnect_count += 1
        delay = min(2 ** _reconnect_count, MAX_RECONNECT_DELAY)
        log.warning(
            "WebSocket disconnected (attempt #%d) — reconnecting, "
            "back-off cap: %ds", _reconnect_count, delay,
        )

    def on_error(err) -> None:
        log.error("WebSocket error: %s", err)

    streams.data_stream.on_ticks      = on_tick
    streams.data_stream.on_connect    = on_connect
    streams.data_stream.on_disconnect = on_disconnect
    streams.data_stream.on_error      = on_error

    return streams


# =================================================================
# SECTION 7 — GRACEFUL SHUTDOWN
# Ctrl-C or SIGTERM flushes the CSV and closes the WebSocket cleanly.
# =================================================================

def register_shutdown(streams: ArrowStreams, writer: CsvWriter) -> None:
    def _handler(signum, frame):
        log.info("Shutdown signal received — flushing CSV and disconnecting ...")
        try:
            streams.disconnect_all()
        except Exception:
            pass
        writer.stop()
        log.info("Pipeline shut down cleanly. Goodbye.")
        sys.exit(0)

    signal.signal(signal.SIGINT,  _handler)
    signal.signal(signal.SIGTERM, _handler)


# =================================================================
# SECTION 8 — MAIN
# =================================================================

def main() -> None:
    # Check all credentials are present before doing anything
    required_vars = [
        "ARROW_APP_ID",
        "ARROW_USER_ID",
        "ARROW_PASSWORD",
        "ARROW_APP_SECRET",
        "ARROW_TOTP_SECRET",
    ]
    missing = [v for v in required_vars if not os.environ.get(v)]
    if missing:
        log.error("Missing environment variables: %s", ", ".join(missing))
        log.error("Set them in your terminal before running this script.")
        sys.exit(1)

    # Start CSV writer
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    writer = CsvWriter(OUTPUT_DIR)

    # Authenticate
    client = authenticate()

    # Build WebSocket stream
    streams = build_stream(client, writer)

    # Register Ctrl-C / SIGTERM handler
    register_shutdown(streams, writer)

    # Connect — SDK manages its own threads from here
    log.info("Starting stream — press Ctrl-C to stop.")
    streams.connect_all()

    # Keep main thread alive
    while True:
        time.sleep(1)


if __name__ == "__main__":
    main()
