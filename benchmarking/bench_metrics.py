"""
BENCHMARKING SUITE — V2.1
benchmarking/bench_metrics.py — Post-Run Analysis Engine

V2.0 Updates:
-------------
- Regex matching optimized to filter out raw base option files and accommodate 
  OS-appended suffixes (e.g., `_2.csv`).
- Telemetry completely rewritten. It successfully calculates Median (P50) and 
  Tail (P99) latencies based on epoch clock syncs.
- Post-analysis scrubber cleans `t1_arrival` and `t2_write` columns and renames 
  files back to production standard.
"""

import argparse
import csv
import math
import os
import re
import statistics
import sys
from collections import defaultdict
from datetime import datetime
from pathlib import Path

_HERE = Path(__file__).parent   # benchmarking/
_ROOT = _HERE.parent            # repo root
RESULTS_DIR = _HERE / "results"


# =================================================================
# SECTION 1 — CONFIGURATION
# =================================================================

# Columns injected during benchmark mode
TELEMETRY_COLS = {"t1_arrival", "t2_write"}

# Filename patterns that identify benchmark CSVs
# e.g. RELIANCE_equity_bench_base_20260730.csv

BENCH_PATTERN = re.compile(
     r"^(?P<base>.+?(?:_equity|_analytics))_(?P<system>bench_base|bench_redis(?:_\d+c)?)(?:_c\d+)?_(?P<date>\d{8})(?:_\d+)?\.csv$"
)   


# =================================================================
# SECTION 2 — ARGS
# =================================================================

def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Benchmark Metrics Analyser")
    parser.add_argument("--dir",        default=str(_ROOT),
                        help="Directory to scan for benchmark CSVs")
    parser.add_argument("--keep-cols",  action="store_true",
                        help="Do not scrub telemetry columns after analysis")
    parser.add_argument("--no-rename",  action="store_true",
                        help="Do not rename files back to production names")
    return parser.parse_args()


# =================================================================
# SECTION 3 — CSV DISCOVERY
# =================================================================

def discover_benchmark_files(scan_dir: Path) -> dict[str, list[Path]]:
    """
    Scans scan_dir for benchmark CSV files.
    Returns dict: system_name -> [Path, ...]
    e.g. {"bench_base": [...], "bench_redis": [...]}
    """
    found: dict[str, list[Path]] = defaultdict(list)
    for path in sorted(scan_dir.glob("*.csv")):
        m = BENCH_PATTERN.match(path.name)
        if m:
            found[m.group("system")].append(path)
    return dict(found)


# =================================================================
# SECTION 4 — METRICS COMPUTATION
# =================================================================

def _safe_float(val: str) -> float | None:
    try:
        return float(val)
    except (ValueError, TypeError):
        return None


def compute_metrics(path: Path) -> dict | None:
    """
    Reads a benchmark CSV and computes all metrics from
    t1_arrival and t2_write columns.
    Returns None if the file lacks telemetry columns.
    """
    rows_read   = 0
    t1_vals: list[float] = []
    t2_vals: list[float] = []
    latencies:  list[float] = []

    try:
        with open(path, newline="", encoding="utf-8") as fh:
            reader = csv.DictReader(fh)
            if reader.fieldnames is None:
                return None
            has_telemetry = (
                "t1_arrival" in reader.fieldnames and
                "t2_write"   in reader.fieldnames
            )
            if not has_telemetry:
                return None

            for row in reader:
                t1 = _safe_float(row.get("t1_arrival", ""))
                t2 = _safe_float(row.get("t2_write",   ""))
                if t1 is None or t2 is None:
                    continue
                if t1 > 0:
                    t1_vals.append(t1)
                if t2 > 0:
                    t2_vals.append(t2)
                if t1 > 0 and t2 > 0:
                    latency_ms = (t2 - t1) * 1000
                    if latency_ms > 0:
                        latencies.append(latency_ms)
                rows_read += 1

    except OSError as exc:
        print(f"[ERROR] Cannot read {path.name}: {exc}")
        return None

    if rows_read == 0:
        return None

    # Duration: time between first tick arriving and last tick written
    valid_t1 = [t for t in t1_vals if t > 0]
    valid_t2 = [t for t in t2_vals if t > 0]
    duration_s = (max(valid_t2) - min(valid_t1)) if (valid_t1 and valid_t2) else 0.0

    # TPS — bucket by floor(t2_write) to get per-second counts
    second_buckets: dict[int, int] = defaultdict(int)
    for t2 in valid_t2:
        second_buckets[int(t2)] += 1
    peak_tps = max(second_buckets.values()) if second_buckets else 0
    avg_tps  = rows_read / duration_s if duration_s > 0 else 0.0

    # Latency percentiles
    sorted_lat = sorted(latencies)
    n          = len(sorted_lat)
    p50 = sorted_lat[int(n * 0.50)] if n > 0 else 0.0
    p99 = sorted_lat[int(n * 0.99)] if n > 0 else 0.0
    mean_lat = statistics.mean(latencies) if latencies else 0.0

    return {
        "file":        path.name,
        "total_ticks": rows_read,
        "duration_s":  round(duration_s, 2),
        "avg_tps":     round(avg_tps,    2),
        "peak_tps":    peak_tps,
        "p50_ms":      round(p50,        4),
        "p99_ms":      round(p99,        4),
        "mean_ms":     round(mean_lat,   4),
    }


# =================================================================
# SECTION 5 — AGGREGATE METRICS ACROSS MULTIPLE FILES PER SYSTEM
# =================================================================

def aggregate_system_metrics(
    paths: list[Path],
    system_name: str,
) -> dict:
    """
    Computes aggregate metrics across all CSV files for one system.
    Individual file metrics are combined — total ticks summed,
    TPS/latency are weighted averages across files.
    """
    all_metrics = []
    for path in paths:
        m = compute_metrics(path)
        if m:
            all_metrics.append(m)

    if not all_metrics:
        return {
            "system":      system_name,
            "files":       len(paths),
            "total_ticks": 0,
            "duration_s":  0,
            "avg_tps":     0,
            "peak_tps":    0,
            "p50_ms":      None,
            "p99_ms":      None,
            "mean_ms":     None,
            "note":        "No telemetry columns found in any file.",
        }

    total_ticks = sum(m["total_ticks"] for m in all_metrics)
    duration_s  = max(m["duration_s"]  for m in all_metrics)
    avg_tps     = round(total_ticks / duration_s, 2) if duration_s > 0 else 0.0
    peak_tps    = max(m["peak_tps"]    for m in all_metrics)

    # Weighted average latency (weighted by tick count)
    def weighted_avg(key: str) -> float:
        total = sum(m["total_ticks"] for m in all_metrics)
        if total == 0:
            return 0.0
        return sum(m[key] * m["total_ticks"] for m in all_metrics) / total

    p50  = weighted_avg("p50_ms")
    p99  = weighted_avg("p99_ms")
    mean = weighted_avg("mean_ms")

    return {
        "system":      system_name,
        "files":       len(all_metrics),
        "total_ticks": total_ticks,
        "duration_s":  round(duration_s, 2),
        "avg_tps":     avg_tps,
        "peak_tps":    peak_tps,
        "p50_ms":      round(p50,  4),
        "p99_ms":      round(p99,  4),
        "mean_ms":     round(mean, 4),
        "note":        "",
    }


# =================================================================
# SECTION 6 — TERMINAL COMPARISON TABLE
# =================================================================

def print_comparison(results: list[dict]) -> None:
    col_w = 22
    metric_w = 28

    divider = "-" * (metric_w + col_w * len(results) + 2)

    print()
    print("=" * len(divider))
    print("  BENCHMARK RESULTS — SIDE-BY-SIDE COMPARISON")
    print("=" * len(divider))
    print()

    # Header row
    header = f"{'Metric':<{metric_w}}"
    for r in results:
        label = r["system"].replace("bench_", "").upper()
        header += f"{label:>{col_w}}"
    print(header)
    print(divider)

    def row(label: str, key: str, fmt: str = "{}") -> None:
        line = f"{label:<{metric_w}}"
        for r in results:
            val = r.get(key)
            if val is None:
                cell = "N/A"
            else:
                try:
                    cell = fmt.format(val)
                except Exception:
                    cell = str(val)
            line += f"{cell:>{col_w}}"
        print(line)

    row("Total Ticks",         "total_ticks", "{:,}")
    row("Duration (s)",        "duration_s",  "{:.1f}s")
    row("Avg TPS",             "avg_tps",     "{:.1f}")
    row("Peak TPS (1s window)","peak_tps",    "{:,}")
    row("P50 Latency (ms)",    "p50_ms",      "{:.4f}")
    row("P99 Latency (ms)",    "p99_ms",      "{:.4f}")
    row("Mean Latency (ms)",   "mean_ms",     "{:.4f}")
    row("Files Analysed",      "files",       "{}")
    print(divider)

    # Winner callout for head-to-head
    if len(results) == 2:
        print()
        r_base  = next((r for r in results if "base"  in r["system"]), None)
        r_redis = next((r for r in results if "redis" in r["system"]), None)
        if r_base and r_redis and r_base["p50_ms"] and r_redis["p50_ms"]:
            if r_redis["p50_ms"] < r_base["p50_ms"]:
                delta = r_base["p50_ms"] - r_redis["p50_ms"]
                print(f"  [RESULT] Redis is faster by {delta:.4f}ms P50 latency.")
            elif r_base["p50_ms"] < r_redis["p50_ms"]:
                delta = r_redis["p50_ms"] - r_base["p50_ms"]
                print(f"  [RESULT] Base System is faster by {delta:.4f}ms P50 latency.")
            else:
                print("  [RESULT] Both systems have identical P50 latency.")

            tps_base  = r_base["avg_tps"]
            tps_redis = r_redis["avg_tps"]
            winner = "Redis" if tps_redis > tps_base else "Base System"
            print(f"  [RESULT] Higher avg TPS: {winner} "
                  f"({max(tps_base, tps_redis):.1f} vs {min(tps_base, tps_redis):.1f})")
    print()


# =================================================================
# SECTION 7 — CSV REPORT WRITER
# =================================================================

def save_report(results: list[dict], mode_label: str) -> Path:
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")

    if mode_label == "compare":
        filename = f"benchmark_compare_{timestamp}.csv"
    elif "base" in mode_label:
        filename = f"benchmark_base_system_{timestamp}.csv"
    else:
        filename = f"benchmark_redis_system_{timestamp}.csv"

    out_path = RESULTS_DIR / filename

    fieldnames = [
        "system", "files", "total_ticks", "duration_s",
        "avg_tps", "peak_tps", "p50_ms", "p99_ms", "mean_ms", "note",
    ]

    try:
        with open(out_path, "w", newline="", encoding="utf-8") as fh:
            writer = csv.DictWriter(fh, fieldnames=fieldnames)
            writer.writeheader()
            for r in results:
                writer.writerow({k: r.get(k, "") for k in fieldnames})
        print(f"[INFO] Report saved: {out_path}")
    except OSError as exc:
        print(f"[ERROR] Could not save report: {exc}")

    return out_path


# =================================================================
# SECTION 8 — TELEMETRY SCRUBBER & FILE RENAMER
# Removes t1_arrival and t2_write columns from data files and
# renames bench_* files back to standard production names.
# =================================================================

def scrub_and_rename(path: Path, keep_cols: bool, no_rename: bool) -> None:
    if keep_cols and no_rename:
        return

    # Read all rows
    try:
        with open(path, newline="", encoding="utf-8") as fh:
            reader    = csv.DictReader(fh)
            orig_cols = reader.fieldnames or []
            rows      = list(reader)
    except OSError as exc:
        print(f"[WARN] Cannot read {path.name} for scrubbing: {exc}")
        return

    # Remove telemetry columns
    if not keep_cols:
        clean_cols = [c for c in orig_cols if c not in TELEMETRY_COLS]
        clean_rows = [{k: r[k] for k in clean_cols} for r in rows]
    else:
        clean_cols = orig_cols
        clean_rows = rows

    # Write cleaned data back to the same path
    try:
        with open(path, "w", newline="", encoding="utf-8") as fh:
            writer = csv.DictWriter(fh, fieldnames=clean_cols)
            writer.writeheader()
            writer.writerows(clean_rows)
        if not keep_cols:
            print(f"  [SCRUBBED] Telemetry columns removed from {path.name}")
    except OSError as exc:
        print(f"[WARN] Cannot write scrubbed data to {path.name}: {exc}")
        return

    # Rename to production filename
    if no_rename:
        return

    m = BENCH_PATTERN.match(path.name)
    if not m:
        return

    prod_name = f"{m.group('base')}_{m.group('date')}.csv"
    prod_path = path.parent / prod_name

    # Don't overwrite an existing production file
    if prod_path.exists():
        print(f"  [SKIP RENAME] {prod_name} already exists — keeping bench filename.")
        return

    try:
        path.rename(prod_path)
        print(f"  [RENAMED] {path.name} -> {prod_name}")
    except OSError as exc:
        print(f"  [WARN] Could not rename {path.name}: {exc}")


# =================================================================
# SECTION 9 — MAIN
# =================================================================

def main() -> None:
    args     = parse_args()
    scan_dir = Path(args.dir)

    print()
    print("=" * 60)
    print("  BENCHMARK METRICS ANALYSER — V2.1")
    print("=" * 60)
    print(f"  Scanning : {scan_dir}")
    print()

    # Discover benchmark CSVs
    found = discover_benchmark_files(scan_dir)

    if not found:
        print("[WARN] No benchmark CSV files found in", scan_dir)
        print("       Ensure BENCHMARK_MODE=1 was active during the session.")
        print("       Expected filename pattern: SYMBOL_bench_base_YYYYMMDD.csv")
        sys.exit(0)

    print(f"[INFO] Found benchmark files:")
    for system, paths in found.items():
        for p in paths:
            print(f"  [{system}] {p.name}")
    print()

    # Compute metrics per system
    all_results: list[dict] = []
    for system_name, paths in sorted(found.items()):
        print(f"[INFO] Analysing {system_name} ({len(paths)} file(s))...")
        result = aggregate_system_metrics(paths, system_name)
        all_results.append(result)
        if result.get("note"):
            print(f"  [NOTE] {result['note']}")

    if not all_results:
        print("[ERROR] No metrics could be computed. Check CSV telemetry columns.")
        sys.exit(1)

    # Print comparison table
    print_comparison(all_results)

    # Determine report mode label
    systems = [r["system"] for r in all_results]
    if len(systems) >= 2:
        mode_label = "compare"
    elif "bench_base" in systems:
        mode_label = "base"
    else:
        mode_label = "redis"

    # Save report
    save_report(all_results, mode_label)

    # Scrub telemetry and rename files
    print()
    print("[INFO] Cleaning up benchmark data files...")
    for system_name, paths in found.items():
        for path in paths:
            scrub_and_rename(path, args.keep_cols, args.no_rename)

    print()
    print("[INFO] Analysis complete.")


if __name__ == "__main__":
    main()