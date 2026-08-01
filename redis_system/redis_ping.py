"""
redis_system/redis_ping.py — Redis Connectivity & Latency Health Check
"""

import statistics
import time
import redis


# =================================================================
# SECTION 1 — CONFIGURATION
# =================================================================

REDIS_HOST = "127.0.0.1"
REDIS_PORT = 6379
REDIS_DB   = 0

PING_SAMPLES = 1000
LATENCY_WARN_THRESHOLD_MS = 3.0


# =================================================================
# SECTION 2 — CONNECTION
# =================================================================

def connect() -> redis.Redis:
    client = redis.Redis(
        host=REDIS_HOST,
        port=REDIS_PORT,
        db=REDIS_DB,
        socket_connect_timeout=5,
        socket_timeout=5,
        decode_responses=True,
    )
    return client


# =================================================================
# SECTION 3 — BASELINE LATENCY SAMPLER
# =================================================================

def run_ping_check(client: redis.Redis) -> list[float]:
    samples: list[float] = []
    print(f"[INFO] Collecting {PING_SAMPLES} round-trip samples...")

    for i in range(PING_SAMPLES):
        t_start = time.perf_counter()
        client.ping()
        t_end   = time.perf_counter()

        latency_ms = (t_end - t_start) * 1000
        samples.append(latency_ms)

        if (i + 1) % 100 == 0:
            batch = samples[-100:]
            batch_avg = statistics.mean(batch)
            print(f"  Samples {i - 98:>4} - {i + 1:<4} | Batch avg: {batch_avg:.4f} ms")

    return samples


def run_stream_check(client: redis.Redis) -> list[float]:
    stream_key = "redis:latency_probe"
    samples: list[float] = []

    client.delete(stream_key)
    sample_count = min(PING_SAMPLES, 500)
    print(f"[INFO] Collecting {sample_count} XADD/XREAD round-trip samples...")

    for i in range(sample_count):
        payload = {
            "t1":    str(time.perf_counter()),
            "token": "0",
            "ltp":   "100000",
        }

        t_start  = time.perf_counter()
        entry_id = client.xadd(stream_key, payload)
        result   = client.xrange(stream_key, entry_id, entry_id)
        t_end    = time.perf_counter()

        latency_ms = (t_end - t_start) * 1000
        samples.append(latency_ms)

        if (i + 1) % 100 == 0:
            batch    = samples[-100:]
            batch_avg = statistics.mean(batch)
            print(f"  Samples {i - 98:>4} - {i + 1:<4} | Batch avg: {batch_avg:.4f} ms")

    client.delete(stream_key)
    return samples


# =================================================================
# SECTION 4 — REPORT PRINTER
# =================================================================

def print_report(label: str, samples: list[float]) -> None:
    sorted_samples = sorted(samples)
    n = len(sorted_samples)

    median  = statistics.median(sorted_samples)
    mean    = statistics.mean(sorted_samples)
    minimum = sorted_samples[0]
    maximum = sorted_samples[-1]
    p95     = sorted_samples[int(n * 0.95)]
    p99     = sorted_samples[int(n * 0.99)]
    stdev   = statistics.stdev(sorted_samples)

    print()
    print("=" * 55)
    print(f"  {label}")
    print("=" * 55)
    print(f"  Samples collected : {n:,}")
    print(f"  Min latency       : {minimum:.4f} ms")
    print(f"  Median (P50)      : {median:.4f} ms")
    print(f"  Mean              : {mean:.4f} ms")
    print(f"  P95               : {p95:.4f} ms")
    print(f"  P99               : {p99:.4f} ms")
    print(f"  Max latency       : {maximum:.4f} ms")
    print(f"  Std deviation     : {stdev:.4f} ms")
    print("-" * 55)

    if median < 0.5:
        verdict = "EXCELLENT — Redis socket connection optimal."
    elif median < LATENCY_WARN_THRESHOLD_MS:
        verdict = "ACCEPTABLE — minor WSL2 network overhead."
    else:
        verdict = f"WARNING — latency above {LATENCY_WARN_THRESHOLD_MS}ms."

    print(f"  Verdict           : {verdict}")
    print("=" * 55)
    print()


# =================================================================
# SECTION 5 — MAIN
# =================================================================

def main() -> None:
    print()
    print("=" * 55)
    print("  REDIS SYSTEM — Connection Health Check")
    print(f"  Target: {REDIS_HOST}:{REDIS_PORT}")
    print("=" * 55)
    print()

    print("[INFO] Connecting to Redis...", end=" ", flush=True)
    try:
        client = connect()
        response = client.ping()
        if not response:
            raise ConnectionError("PING returned False.")
        print("OK")
        info = client.info("server")
        print(f"[INFO] Redis version : {info.get('redis_version', 'unknown')}")
        print(f"[INFO] Memory used   : {info.get('used_memory_human', 'unknown')}")
    except redis.exceptions.ConnectionError as exc:
        print(f"\n[ERROR] Cannot reach Redis at {REDIS_HOST}:{REDIS_PORT}")
        print("  Make sure Redis is running: sudo service redis-server start")
        return

    print()
    ping_samples = run_ping_check(client)
    print_report("PING Round-Trip Latency (Raw Socket)", ping_samples)

    stream_samples = run_stream_check(client)
    print_report("XADD + XREAD Round-Trip Latency (Stream I/O)", stream_samples)


if __name__ == "__main__":
    main()