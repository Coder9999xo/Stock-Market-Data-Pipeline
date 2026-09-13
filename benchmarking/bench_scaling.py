"""
BENCHMARKING SUITE — V2.1
benchmarking/bench_scaling.py — Automated Consumer Scaling Runner

What this does
--------------
Runs Redis-only benchmark sessions automatically, stepping from 1 to
MAX_CONSUMERS consumers per run. After each run calls bench_metrics
to compute P50, P99, avg TPS, and peak TPS.

Produces:
  1. Terminal table — P99 latency and throughput vs consumer count
  2. benchmarking/results/consumer_scaling_curve_TIMESTAMP.csv
  3. benchmarking/results/consumer_scaling_p99_curve.png

Usage
-----
(venv) python benchmarking/bench_scaling.py

Optional flags:
  --duration 60         Seconds per scaling run (default 60)
  --max-consumers 5     Max consumers to test (default 5)
  --keep-files          Keep benchmark CSVs after analysis
"""

import argparse
import csv
import os
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path

_HERE = Path(__file__).parent   # benchmarking/
_ROOT = _HERE.parent            # repo root
RESULTS_DIR = _HERE / "results"

# Import instrument search UI from bench_launcher
sys.path.insert(0, str(_HERE))
from bench_launcher import (
    load_instrument_master,
    build_batch,
    check_credentials,
    check_redis,
    _get_int_choice,
)

# Import bench_metrics analysis logic
from bench_metrics import aggregate_system_metrics, BENCH_PATTERN


# =================================================================
# SECTION 1 — ARGS
# =================================================================

def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Consumer Scaling Benchmark Runner")
    parser.add_argument("--duration",      type=int, default=60,
                        help="Seconds per scaling run (default 60)")
    parser.add_argument("--max-consumers", type=int, default=5,
                        help="Maximum consumers to test (default 5)")
    parser.add_argument("--keep-files",    action="store_true",
                        help="Keep benchmark CSVs after analysis")
    parser.add_argument("--tokens",        type=str, default="",
                        help="Comma-separated tokens to bypass UI")
    parser.add_argument("--layout",        type=str, default="COMBINED",
                        help="Force SPLIT or COMBINED layout")
    parser.add_argument("--single-run",    action="store_true",
                        help="Run ONLY the max-consumers count, skip the loop")
    return parser.parse_args()


# =================================================================
# SECTION 2 — SINGLE SCALING RUN
# =================================================================

PRODUCER_HEADSTART = 3


def run_scaling_test(
    token_str: str,
    child_env: dict,
    num_consumers: int,
    duration: int,
    system_name: str,
    layout: str,
) -> list[Path]:
    date_str   = datetime.now().strftime("%Y%m%d")
    stream_key = f"scale:ticks:n{num_consumers}_{date_str}"

    run_env = child_env.copy()
    run_env["BENCHMARK_MODE"] = "1"
    run_env["SYSTEM_NAME"]    = system_name

    print(f"\n[SCALE] Run: {num_consumers} consumer(s) | stream: {stream_key}")
    print(f"[SCALE] Duration: {duration}s")

    producer_cmd = [
        sys.executable,
        str(_ROOT / "redis_system" / "redis_producer.py"),
        "--tokens",     token_str,
        "--stream-key", stream_key,
    ]
    producer = subprocess.Popen(
        producer_cmd, env=run_env, cwd=str(_ROOT),
        creationflags=subprocess.CREATE_NEW_CONSOLE,
    )
    print(f"[SCALE] Producer started (PID: {producer.pid}).")
    print(f"[SCALE] Waiting {PRODUCER_HEADSTART}s for producer to initialise...")
    time.sleep(PRODUCER_HEADSTART)

    consumers: list[subprocess.Popen] = []
    for n in range(1, num_consumers + 1):
        consumer_id  = f"c{n}"
        consumer_cmd = [
            sys.executable,
            str(_ROOT / "redis_system" / "redis_consumer.py"),
            "--tokens",      token_str,
            "--stream-key",  stream_key,
            "--layout",      layout,
            "--consumer-id", consumer_id,
        ]
        consumer = subprocess.Popen(
            consumer_cmd, env=run_env, cwd=str(_ROOT),
            creationflags=subprocess.CREATE_NEW_CONSOLE,
        )
        consumers.append(consumer)
        print(f"[SCALE] Consumer {consumer_id} started (PID: {consumer.pid}).")
        if n < num_consumers:
            time.sleep(0.5)

    print(f"[SCALE] Running for {duration}s...")
    try:
        for remaining in range(duration, 0, -1):
            print(f"  [TIMER] {remaining:3d}s remaining...", end="\r")
            time.sleep(1)
        print()
    except KeyboardInterrupt:
        print("\n[SCALE] Run interrupted.")

    print("[SCALE] Stopping processes...")
    for proc in [producer] + consumers:
        if proc.poll() is None:
            try:
                proc.terminate()
                proc.wait(timeout=5)
            except Exception:
                pass
    print("[SCALE] All processes stopped.")
    time.sleep(2)

    produced = [
        p for p in _ROOT.glob("*.csv")
        if system_name in p.name and (
            "_equity_" in p.name or 
            "_analytics_" in p.name or 
            "redis_combined" in p.name
        )
    ]
    print(f"[SCALE] Found {len(produced)} benchmark CSV file(s).")
    return produced


# =================================================================
# SECTION 3 — METRICS EXTRACTION
# =================================================================

def extract_run_metrics(
    csv_files: list[Path],
    num_consumers: int,
    system_name: str,
) -> dict:
    result = aggregate_system_metrics(csv_files, system_name)
    result["num_consumers"] = num_consumers
    return result


# =================================================================
# SECTION 4 — CLEANUP
# =================================================================

def cleanup_files(csv_files: list[Path], keep: bool) -> None:
    if keep:
        return
    for path in csv_files:
        try:
            path.unlink()
        except OSError:
            pass
    if csv_files:
        print(f"[SCALE] Cleaned up {len(csv_files)} file(s).")


# =================================================================
# SECTION 5 — TERMINAL TABLE
# =================================================================

def print_scaling_table(results: list[dict]) -> None:
    print()
    print("=" * 70)
    print("  CONSUMER SCALING RESULTS")
    print("=" * 70)
    cols = ["Consumers", "Total Ticks", "Avg TPS", "Peak TPS", "P50 (ms)", "P99 (ms)"]
    header = (
        f"{cols[0]:>10} | {cols[1]:>12} | {cols[2]:>8} | "
        f"{cols[3]:>9} | {cols[4]:>9} | {cols[5]:>9}"
    )
    print(header)
    print("-" * 70)
    for r in results:
        p50 = f"{r['p50_ms']:.4f}" if r["p50_ms"] is not None else "N/A"
        p99 = f"{r['p99_ms']:.4f}" if r["p99_ms"] is not None else "N/A"
        print(
            f"{r['num_consumers']:>10} | "
            f"{r['total_ticks']:>12,} | "
            f"{r['avg_tps']:>8.1f} | "
            f"{r['peak_tps']:>9} | "
            f"{p50:>9} | "
            f"{p99:>9}"
        )
    print("=" * 70)
    print()


# =================================================================
# SECTION 6 — SAVE RESULTS CSV
# =================================================================

def save_scaling_csv(results: list[dict]) -> Path:
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    out_path  = RESULTS_DIR / f"consumer_scaling_curve_{timestamp}.csv"
    fieldnames = [
        "num_consumers", "total_ticks", "duration_s",
        "avg_tps", "peak_tps", "p50_ms", "p99_ms", "mean_ms", "note",
    ]
    with open(out_path, "w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames)
        writer.writeheader()
        for r in results:
            writer.writerow({k: r.get(k, "") for k in fieldnames})
    print(f"[INFO] Saved: {out_path}")
    return out_path


# =================================================================
# SECTION 7 — PLOT SCALING CURVE
# =================================================================

def plot_scaling_curve(results: list[dict]) -> None:
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        print("[INFO] matplotlib not installed — skipping chart.")
        print("       pip install matplotlib  to enable.")
        return

    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    out_path  = RESULTS_DIR / "consumer_scaling_p99_curve.png"
    consumers = [r["num_consumers"] for r in results]
    p99_vals  = [r["p99_ms"] or 0   for r in results]
    tps_vals  = [r["avg_tps"]       for r in results]

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12, 5))
    fig.suptitle("Redis Consumer Scaling Benchmark", fontsize=14, fontweight="bold")

    ax1.plot(consumers, p99_vals, marker="o", color="crimson", linewidth=2)
    ax1.fill_between(consumers, p99_vals, alpha=0.1, color="crimson")
    ax1.set_xlabel("Number of Consumers")
    ax1.set_ylabel("P99 Latency (ms)")
    ax1.set_title("P99 Latency vs Consumer Count")
    ax1.set_xticks(consumers)
    ax1.grid(True, linestyle="--", alpha=0.5)
    for x, y in zip(consumers, p99_vals):
        ax1.annotate(f"{y:.2f}ms", (x, y), textcoords="offset points",
                     xytext=(0, 8), ha="center", fontsize=9)

    ax2.plot(consumers, tps_vals, marker="s", color="steelblue", linewidth=2)
    ax2.fill_between(consumers, tps_vals, alpha=0.1, color="steelblue")
    ax2.set_xlabel("Number of Consumers")
    ax2.set_ylabel("Avg TPS")
    ax2.set_title("Throughput vs Consumer Count")
    ax2.set_xticks(consumers)
    ax2.grid(True, linestyle="--", alpha=0.5)
    for x, y in zip(consumers, tps_vals):
        ax2.annotate(f"{y:.1f}", (x, y), textcoords="offset points",
                     xytext=(0, 8), ha="center", fontsize=9)

    plt.tight_layout()
    plt.savefig(out_path, dpi=150, bbox_inches="tight")
    plt.close()
    print(f"[INFO] Chart saved: {out_path}")


# =================================================================
# SECTION 8 — MAIN
# =================================================================

def main() -> None:
    args = parse_args()

    print()
    print("=" * 60)
    print("  CONSUMER SCALING BENCHMARK — V2.1")
    print("=" * 60)
    print()

    check_credentials()
    check_redis()

    # Interactive batch builder — same UI as all launchers
    master = load_instrument_master()
    
    if args.tokens:
        token_list = [int(t.strip()) for t in args.tokens.split(",") if t.strip()]
        batch = [v for k, v in master.items() if v["token"] in token_list]
        if not batch:
            print("[ERROR] Provided tokens not found in master list.")
            sys.exit(1)
        print(f"\n[INFO] UI Bypassed. Loaded {len(batch)} instruments from CLI.")
    else:
        print("\n[INFO] Select instruments to benchmark.")
        batch = build_batch(master)
        if not batch:
            print("[ERROR] No instruments selected. Exiting.")
            sys.exit(0)

    # Build token string and ARROW_TOKEN_*_META env vars from the batch
    token_str = ",".join(str(i["token"]) for i in batch)
    child_env = os.environ.copy()
    for inst in batch:
        child_env[f"ARROW_TOKEN_{inst['token']}_META"] = (
            f"{inst['symbol']}|{inst['type']}|{inst['strike']}|{inst['expiry']}"
        )

    max_consumers = args.max_consumers
    duration      = args.duration
    est_minutes   = (max_consumers * (duration + PRODUCER_HEADSTART + 12)) / 60

    print()
    print("-" * 60)
    print("SCALING RUN CONFIGURATION:")
    print(f"  Assets         : {[i['key'] for i in batch]}")
    print(f"  Tokens         : {token_str}")
    print(f"  Consumer range : 1 to {max_consumers}")
    print(f"  Duration/run   : {duration}s")
    print(f"  Est. total     : ~{est_minutes:.0f} minutes")
    print("-" * 60)
    print()

    confirm = input("[?] Start scaling benchmark? (y/n): ").strip().lower()
    if confirm != "y":
        print("[INFO] Cancelled.")
        sys.exit(0)

    all_results: list[dict] = []

    if args.single_run:
        consumer_range = [max_consumers]
    else:
        consumer_range = range(1, max_consumers + 1)

    for n in consumer_range:
        system_name = f"bench_redis_{n}c"
        try:
            csv_files = run_scaling_test(
                token_str=token_str,
                child_env=child_env,
                num_consumers=n,
                duration=duration,
                system_name=system_name,
                layout=args.layout,
            )
            if csv_files:
                metrics = extract_run_metrics(csv_files, n, system_name)
                all_results.append(metrics)
                p99 = metrics.get("p99_ms", "N/A")
                print(
                    f"[SCALE] Run {n} complete — "
                    f"Ticks: {metrics['total_ticks']} | "
                    f"Avg TPS: {metrics['avg_tps']:.1f} | "
                    f"P99: {p99} ms"
                )
                cleanup_files(csv_files, args.keep_files)
            else:
                print(f"[WARN] Run {n}: no benchmark CSVs produced.")
                all_results.append({
                    "num_consumers": n,
                    "total_ticks":   0,
                    "duration_s":    duration,
                    "avg_tps":       0.0,
                    "peak_tps":      0,
                    "p50_ms":        None,
                    "p99_ms":        None,
                    "mean_ms":       None,
                    "note":          "No CSVs produced",
                })
        except KeyboardInterrupt:
            print(f"\n[SCALE] Interrupted at consumer count {n}.")
            break

        if n < max_consumers:
            cooldown = 10
            print(f"[SCALE] Cooldown {cooldown}s before next run...")
            time.sleep(cooldown)

    if not all_results:
        print("[ERROR] No results collected.")
        sys.exit(1)

    print_scaling_table(all_results)
    save_scaling_csv(all_results)
    plot_scaling_curve(all_results)
    print("[INFO] Scaling benchmark complete.")


if __name__ == "__main__":
    main()