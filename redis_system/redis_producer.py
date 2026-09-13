"""
REDIS MARKET DATA RECORDER — V2.1
redis_system/redis_producer.py — Redis Streams Tick Producer

V2.0 Updates:
-------------
- Implemented Pipeline Batching (BATCH_SIZE = 10) to drastically reduce
  network transport latency and socket exhaustion.
- Failsafe 50ms flush interval ensures no ticks sit stale during slow markets.
- Telemetry injected via `BENCHMARK_MODE` (t1_arrival epoch timestamp).
"""
import argparse
import logging
import os
import sys
import time
import time as _time
import threading
import queue

import redis
from pyarrow_client import ArrowClient, ArrowStreams, DataMode


# =================================================================
# SECTION 1 — CONFIGURATION
# =================================================================

REDIS_HOST  = "127.0.0.1"
REDIS_PORT  = 6379
REDIS_DB    = 0

STREAM_MAXLEN = 10_000
BATCH_SIZE    = 10
FLUSH_INTERVAL_SECONDS = 0.01   # 10ms

STREAM_KEY   = "ticks:default"  # overwritten in main()
WATCH_TOKENS: list[int] = []    # overwritten in main()

STREAM_MODE = DataMode.FULL
MAX_RECONNECT_DELAY = 60


# =================================================================
# SECTION 2 — LOGGING & ARGS
# =================================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("redis_producer")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Redis Producer")
    parser.add_argument("--stream-key", default="ticks:default")
    parser.add_argument("--tokens",     required=True,
                        help="Comma-separated token IDs")
    return parser.parse_args()


# =================================================================
# SECTION 3 — REDIS CONNECTION POOL
# =================================================================

def build_redis_client() -> redis.Redis:
    pool = redis.ConnectionPool(
        host=REDIS_HOST,
        port=REDIS_PORT,
        db=REDIS_DB,
        max_connections=4,
        socket_connect_timeout=5,
        socket_timeout=5,
        decode_responses=True,
    )
    client = redis.Redis(connection_pool=pool)
    client.ping()
    return client


# =================================================================
# SECTION 4 — PIPELINE FLUSH THREAD
# =================================================================

_internal_queue: queue.Queue = queue.Queue()
_STOP = object()

_ticks_produced  = 0
_ticks_flushed   = 0
_counter_lock    = threading.Lock()


def _flush_thread(r: redis.Redis) -> None:
    global _ticks_flushed

    pipe        = r.pipeline(transaction=False)
    batch       = []
    last_flush  = time.perf_counter()

    while True:
        deadline = last_flush + FLUSH_INTERVAL_SECONDS

        while len(batch) < BATCH_SIZE:
            timeout = max(0.0, deadline - time.perf_counter())
            try:
                item = _internal_queue.get(timeout=timeout)
            except queue.Empty:
                break

            if item is _STOP:
                if batch:
                    _send_batch(pipe, batch)
                log.info("Flush thread stopped. Total flushed: %d", _ticks_flushed)
                return

            batch.append(item)

        if batch:
            _send_batch(pipe, batch)
            batch = []

        last_flush = time.perf_counter()


def _send_batch(pipe, batch: list[dict]) -> None:
    global _ticks_flushed

    for payload in batch:
        pipe.xadd(STREAM_KEY, payload, maxlen=STREAM_MAXLEN, approximate=True)

    try:
        pipe.execute()
        with _counter_lock:
            _ticks_flushed += len(batch)
    except redis.RedisError as exc:
        log.error("Redis pipeline flush failed: %s", exc)
    finally:
        pipe.reset()


# =================================================================
# SECTION 5 — TICK SERIALISER
# =================================================================

def serialise_tick(tick) -> dict:
    payload = {
        "token":      str(getattr(tick, "token",      "")),
        "ltp":        str(getattr(tick, "ltp",        "")),
        "net_change": str(getattr(tick, "net_change", "")),
        "open":       str(getattr(tick, "open",       "")),
        "high":       str(getattr(tick, "high",       "")),
        "low":        str(getattr(tick, "low",        "")),
        "close":      str(getattr(tick, "close",      "")),
        "volume":     str(getattr(tick, "volume",     "")),
        "avg_price":  str(getattr(tick, "avg_price",  "")),
    }
    if os.environ.get("BENCHMARK_MODE") == "1":
        payload["t1_arrival"] = str(time.time())
    return payload


# =================================================================
# SECTION 6 — AUTHENTICATION
# =================================================================

def authenticate() -> ArrowClient:
    log.info("Authenticating with Arrow Trade...")
    client = ArrowClient(app_id=os.environ["ARROW_APP_ID"])
    client.auto_login(
        user_id=os.environ["ARROW_USER_ID"],
        password=os.environ["ARROW_PASSWORD"],
        api_secret=os.environ["ARROW_APP_SECRET"],
        totp_secret=os.environ["ARROW_TOTP_SECRET"],
    )
    user = client.get_user_details()
    log.info("Authenticated as: %s", user.get("name", "Unknown"))
    return client


# =================================================================
# SECTION 7 — WEBSOCKET STREAM
# =================================================================

_reconnect_count = 0


def build_stream(client: ArrowClient) -> ArrowStreams:
    global _reconnect_count, _ticks_produced

    streams = ArrowStreams(
        appID=client.app_id,
        token=client.get_token(),
        debug=False,
    )

    def on_tick(tick) -> None:
        global _ticks_produced
        try:
            payload = serialise_tick(tick)
            try:
                _internal_queue.put(payload, timeout=0.1)
            except queue.Full:
                log.warning("Internal queue full — tick dropped.")
                return
            with _counter_lock:
                _ticks_produced += 1
        except Exception as exc:
            log.warning("Tick serialisation error: %s", exc)

    def on_connect() -> None:
        global _reconnect_count
        _reconnect_count = 0
        log.info("WebSocket connected — subscribing %d tokens...", len(WATCH_TOKENS))
        streams.subscribe_market_data(STREAM_MODE, WATCH_TOKENS)

    def on_disconnect() -> None:
        global _reconnect_count
        _reconnect_count += 1
        delay = min(2 ** _reconnect_count, MAX_RECONNECT_DELAY)
        log.warning(
            "WebSocket disconnected. Retrying in %ds (attempt #%d)",
            delay, _reconnect_count,
        )

    def on_error(err) -> None:
        log.error("WebSocket error: %s", err)

    streams.data_stream.on_ticks      = on_tick
    streams.data_stream.on_connect    = on_connect
    streams.data_stream.on_disconnect = on_disconnect
    streams.data_stream.on_error      = on_error

    return streams


# =================================================================
# SECTION 8 — MAIN
# =================================================================

def main() -> None:
    global STREAM_KEY, WATCH_TOKENS

    args = parse_args()
    STREAM_KEY   = args.stream_key
    WATCH_TOKENS = [int(t.strip()) for t in args.tokens.split(",") if t.strip()]

    required = [
        "ARROW_APP_ID", "ARROW_USER_ID", "ARROW_PASSWORD",
        "ARROW_APP_SECRET", "ARROW_TOTP_SECRET",
    ]
    missing = [k for k in required if not os.environ.get(k)]
    if missing:
        log.error("Missing environment variables: %s", ", ".join(missing))
        sys.exit(1)

    print()
    print("=" * 55)
    print("  REDIS PRODUCER — Arrow Trade Tick Ingestion")
    print("=" * 55)
    print()

    log.info("Connecting to Redis at %s:%d...", REDIS_HOST, REDIS_PORT)
    try:
        r = build_redis_client()
        log.info("Redis connection OK.")
    except redis.exceptions.ConnectionError as exc:
        log.error("Cannot connect to Redis: %s", exc)
        sys.exit(1)

    r.delete(STREAM_KEY)
    log.info("Stream key '%s' cleared and ready.", STREAM_KEY)

    flush_t = threading.Thread(
        target=_flush_thread,
        args=(r,),
        name="redis-flush",
        daemon=True,
    )
    flush_t.start()

    arrow_client = authenticate()
    streams      = build_stream(arrow_client)

    log.info("Connecting to Arrow Trade data stream...")
    log.info("Publishing to Redis stream: %s", STREAM_KEY)
    log.info("Tokens: %s", WATCH_TOKENS)
    log.info("Press Ctrl-C to stop.")
    print()

    streams.connect_all()

    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        log.info("Stopping producer...")
        _internal_queue.put(_STOP)
        flush_t.join(timeout=5)
        try:
            streams.disconnect_all()
        except Exception:
            pass
        log.info(
            "Producer stopped. Total produced: %d | Total flushed: %d",
            _ticks_produced, _ticks_flushed,
        )


if __name__ == "__main__":
    main()