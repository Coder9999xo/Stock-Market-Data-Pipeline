"""
BENCHMARKING SUITE — V2.1
benchmarking/bench_launcher.py — Master Benchmark Launcher

What this does
--------------
Reuses the same instrument search UI as base_system and redis_system
launchers. Lets you run a timed benchmark session against:
  1. Base System only    (base_system/worker.py)
  2. Redis System only   (redis_system/redis_producer + redis_consumer)
  3. Both head-to-head   (all three processes simultaneously)

How telemetry works
--------------------
Sets BENCHMARK_MODE=1 in the child environment. When worker.py,
redis_producer.py, and redis_consumer.py detect this env var they
append two extra columns to every CSV row:
  t1_arrival  — perf_counter when the tick enters on_tick()
  t2_write    — perf_counter immediately before the CSV flush

Also sets SYSTEM_NAME (bench_base or bench_redis) so head-to-head
runs write to separate files that don't overwrite each other:
  RELIANCE_equity_bench_base_20260730.csv
  RELIANCE_equity_bench_redis_20260730.csv

After the session ends, run bench_metrics.py to analyse the CSVs
and produce the comparison report. Keeping analysis post-mortem
means zero observer-effect overhead during the live stream.

Usage
-----
(venv) python benchmarking/bench_launcher.py
"""

import csv
import io
import os
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path

import requests
from prompt_toolkit import prompt
from prompt_toolkit.completion import WordCompleter


import logging
log = logging.getLogger("bench_launcher")
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(message)s",
    datefmt="%H:%M:%S",
)

# Repo root is one level up from this file
_HERE = Path(__file__).parent          # benchmarking/
_ROOT = _HERE.parent                   # repo root


# =================================================================
# SECTION 1 — CONSTANTS
# =================================================================

INSTRUMENT_MASTER_URL = "https://edge.arrow.trade/all"
LOCAL_INSTRUMENT_FILE = str(_ROOT / "redis_system" / "instruments.csv")
MAX_CONCURRENT        = 5
SPAWN_GATE_SECONDS    = 20

# Tracked processes per mode
# Each entry: {"procs": [Popen, ...], "label": str, "assets": [...]}
active_sessions: list[dict] = []


# =================================================================
# SECTION 2 — STARTUP CHECKS
# =================================================================

def check_venv() -> None:
    if sys.prefix == sys.base_prefix:
        print("[ERROR] Not inside a virtual environment.")
        print("[INFO]  Run:  venv\\Scripts\\activate  then retry.")
        sys.exit(1)


def check_credentials() -> None:
    required = [
        "ARROW_APP_ID", "ARROW_USER_ID", "ARROW_PASSWORD",
        "ARROW_APP_SECRET", "ARROW_TOTP_SECRET",
    ]
    missing = [k for k in required if not os.environ.get(k)]
    if missing:
        print(f"[ERROR] Missing credentials: {', '.join(missing)}")
        sys.exit(1)
    print("[INFO] Credentials... OK.")


def check_redis() -> None:
    try:
        import redis
        r = redis.Redis(host="127.0.0.1", port=6379,
                        socket_connect_timeout=3, socket_timeout=3)
        r.ping()
        print("[INFO] Redis... OK.")
    except Exception:
        print("[WARN] Redis not reachable — Redis System mode will fail.")
        print("[INFO] Start Redis in WSL2:  sudo service redis-server start")


# =================================================================
# SECTION 3 — INSTRUMENT MASTER (identical loader to both launchers)
# =================================================================

def _parse_csv_rows(text: str) -> dict:
    master: dict = {}
    reader = csv.DictReader(io.StringIO(text))
    for row in reader:
        try:
            token       = int(row["Token"])
            symbol      = row["Symbol"].strip()
            segment     = row["Segment"].strip()
            opt_type    = row["OptionType"].strip()
            strike      = row["StrikePrice"].strip()
            expiry      = row["Expiry"].strip()
            trading_sym = row["TradingSymbol"].strip()
            if not symbol or not token:
                continue
            if segment == "CM":
                itype, key = "EQUITY", symbol
                display    = f"{symbol} (Equity)"
            elif segment == "FO":
                if opt_type in ("CE", "PE"):
                    itype   = opt_type
                    key     = f"{symbol} {strike} {opt_type} {expiry}"
                    display = f"{symbol} | {opt_type} | Strike {strike} | Exp {expiry}"
                elif opt_type == "XX":
                    itype   = "FUT"
                    key     = f"{symbol} FUT {expiry}"
                    display = f"{symbol} | FUT | Exp {expiry}"
                else:
                    continue
            else:
                continue
            master[key] = {
                "token": token, "type": itype, "symbol": symbol,
                "strike": strike, "expiry": expiry,
                "trading_sym": trading_sym, "display": display, "key": key,
            }
        except (KeyError, ValueError):
            continue
    return master


def load_instrument_master() -> dict:
    if os.path.exists(LOCAL_INSTRUMENT_FILE):
        print("[INFO] Loading instrument master...", end=" ", flush=True)
        try:
            with open(LOCAL_INSTRUMENT_FILE, encoding="utf-8") as fh:
                text = fh.read()
            master = _parse_csv_rows(text)
            if master:
                print(f"Done. ({len(master):,} instruments loaded)")
                return master
            print("Empty — trying live download.")
        except Exception as exc:
            print(f"\n[WARN] {exc} — trying live download.")

    print("[INFO] Downloading instrument master...", end=" ", flush=True)
    try:
        r = requests.get(INSTRUMENT_MASTER_URL, timeout=15)
        r.raise_for_status()
        text   = r.text
        master = _parse_csv_rows(text)
        if not master:
            raise ValueError("No instruments in download.")
        print(f"Done. ({len(master):,} instruments loaded)")
        return master
    except Exception as exc:
        print(f"\n[ERROR] {exc}")
        sys.exit(1)


# =================================================================
# SECTION 4 — INPUT HELPERS
# =================================================================

def _get_text(prompt_str: str, completer=None) -> str | None:
    try:
        raw = prompt(prompt_str, completer=completer).strip() if completer \
              else input(prompt_str).strip()
    except (KeyboardInterrupt, EOFError):
        return None
    return raw if raw else None


def _get_int_choice(prompt_str: str, lo: int, hi: int) -> int | None:
    while True:
        try:
            raw = input(prompt_str).strip()
        except (KeyboardInterrupt, EOFError):
            return None
        if not raw:
            return None
        try:
            val = int(raw)
        except ValueError:
            print(f"[ERROR] Enter a number between {lo} and {hi}.")
            continue
        if lo <= val <= hi:
            return val
        print(f"[ERROR] Out of bounds. Enter {lo}–{hi}.")


# =================================================================
# SECTION 5 — INSTRUMENT SEARCH (identical to both launchers)
# =================================================================

def search_equity(master: dict) -> dict | None:
    equity_keys = [k for k, v in master.items() if v["type"] == "EQUITY"]
    completer   = WordCompleter(equity_keys, ignore_case=True, match_middle=True)
    print()
    raw = _get_text("[?] Type stock name (Enter to skip): ", completer=completer)
    if raw is None:
        return None
    raw = raw.upper()
    if raw in master and master[raw]["type"] == "EQUITY":
        inst = master[raw]
        print(f"[ADDED] {inst['display']} (Token: {inst['token']})")
        return inst
    matches = [k for k in equity_keys if raw in k]
    if not matches:
        print(f"[WARN] No match for '{raw}'.")
        return None
    if len(matches) == 1:
        inst = master[matches[0]]
        print(f"[ADDED] {inst['display']}")
        return inst
    shown = matches[:10]
    for i, m in enumerate(shown, 1):
        print(f"  {i}. {master[m]['display']}")
    choice = _get_int_choice("[?] Pick number: ", 1, len(shown))
    if choice is None:
        return None
    inst = master[shown[choice - 1]]
    print(f"[ADDED] {inst['display']}")
    return inst


def search_derivative(master: dict, base_symbol: str) -> dict | None:
    print()
    print("  1. Futures (FUT)   2. Call (CE)   3. Put (PE)")
    dtype_choice = _get_int_choice("[>] Contract type (Enter to cancel): ", 1, 3)
    if dtype_choice is None:
        return None
    dtype      = {1: "FUT", 2: "CE", 3: "PE"}[dtype_choice]
    deriv_keys = [k for k, v in master.items()
                  if v["type"] == dtype and v["symbol"] == base_symbol]
    if not deriv_keys:
        print(f"[WARN] No {dtype} contracts for {base_symbol}.")
        return None
    completer = WordCompleter(deriv_keys, ignore_case=True, match_middle=True)
    raw = _get_text("[?] Search contract (Enter to cancel): ", completer=completer)
    if raw is None:
        return None
    if raw in master:
        inst = master[raw]
        print(f"[ADDED] {inst['display']}")
        return inst
    matches = [k for k in deriv_keys if raw.upper() in k.upper()]
    if not matches:
        print("[WARN] No match.")
        return None
    if len(matches) == 1:
        inst = master[matches[0]]
        print(f"[ADDED] {inst['display']}")
        return inst
    shown = matches[:10]
    for i, m in enumerate(shown, 1):
        print(f"  {i}. {master[m]['display']}")
    choice = _get_int_choice("[?] Pick number: ", 1, len(shown))
    if choice is None:
        return None
    inst = master[shown[choice - 1]]
    print(f"[ADDED] {inst['display']}")
    return inst


# =================================================================
# SECTION 6 — BATCH BUILDER
# =================================================================

def _edit_drop(batch: list[dict]) -> list[dict]:
    if not batch:
        return batch
    print()
    for i, inst in enumerate(batch, 1):
        print(f"  {i}. {inst['key']}")
    raw = _get_text("[?] Row to delete, ALL to clear, Enter to cancel: ")
    if raw is None:
        return batch
    if raw.upper() == "ALL":
        batch.clear()
        print("[INFO] Batch cleared.")
        return batch
    try:
        idx = int(raw) - 1
        if 0 <= idx < len(batch):
            removed = batch.pop(idx)
            print(f"[INFO] Removed '{removed['key']}'.")
        else:
            print(f"[ERROR] Out of bounds.")
    except ValueError:
        print("[ERROR] Invalid input.")
    return batch


def build_batch(master: dict) -> list[dict]:
    batch: list[dict] = []
    last_symbol: str | None = None

    while True:
        inst = search_equity(master)
        if inst is None:
            if not batch:
                print("[INFO] Empty batch. Returning to menu.")
                return []
        else:
            batch.append(inst)
            last_symbol = inst["symbol"]

        while True:
            print()
            print(f"  Batch: {[i['key'] for i in batch]}")
            print("  1. Add derivative   2. Add stock   3. Launch   4. Edit/Drop")
            choice = _get_int_choice("[>] Select (1-4): ", 1, 4)
            if choice is None:
                return []
            if choice == 1:
                if last_symbol:
                    deriv = search_derivative(master, last_symbol)
                    if deriv:
                        batch.append(deriv)
            elif choice == 2:
                break
            elif choice == 3:
                if not batch:
                    print("[WARN] Batch is empty.")
                    continue
                return batch
            elif choice == 4:
                batch = _edit_drop(batch)


# =================================================================
# SECTION 7 — TEST MODE & DURATION SELECTION
# =================================================================

def select_test_mode() -> int:
    print()
    print("-" * 60)
    print("BENCHMARK TEST MODE:")
    print("  1. Base System Only")
    print("  2. Redis System Only")
    print("  3. Both — Head-to-Head Comparison")
    print("-" * 60)
    while True:
        choice = _get_int_choice("[>] Select mode (1-3): ", 1, 3)
        if choice is not None:
            return choice
        print("[INFO] Please enter 1, 2, or 3.")


def select_duration() -> int:
    print()
    print("  Benchmark duration in seconds (e.g. 60, 120, 300).")
    print("  Press Enter to run until you manually stop with Ctrl-C.")
    while True:
        raw = _get_text("[?] Duration in seconds (or Enter for manual stop): ")
        if raw is None:
            return 0   # 0 = run until Ctrl-C
        try:
            val = int(raw)
            if val > 0:
                return val
            print("[ERROR] Enter a positive number.")
        except ValueError:
            print("[ERROR] Enter a number or press Enter.")


# =================================================================
# SECTION 8 — PROCESS SPAWNING
#
# BENCHMARK_MODE=1  — tells worker/producer/consumer to add telemetry
# SYSTEM_NAME       — tags CSV filenames for head-to-head separation
# cwd=_ROOT         — all CSVs land at repo root consistently
# =================================================================

def _build_child_env(batch: list[dict], system_name: str) -> dict:
    child_env = os.environ.copy()
    child_env["BENCHMARK_MODE"] = "1"
    child_env["SYSTEM_NAME"]    = system_name
    for inst in batch:
        child_env[f"ARROW_TOKEN_{inst['token']}_META"] = (
            f"{inst['symbol']}|{inst['type']}|{inst['strike']}|{inst['expiry']}"
        )
    return child_env


def _build_stream_key(batch: list[dict]) -> str:
    date_str     = datetime.now().strftime("%Y%m%d")
    symbols_seen = []
    for inst in batch:
        label = inst["symbol"] if inst["type"] == "EQUITY" else inst["type"]
        if label not in symbols_seen:
            symbols_seen.append(label)
    return f"bench:ticks:{'_'.join(symbols_seen[:3])}_{date_str}"


def spawn_base(batch: list[dict]) -> list[subprocess.Popen]:
    token_str = ",".join(str(i["token"]) for i in batch)
    env       = _build_child_env(batch, "bench_base")
    cmd = [
        sys.executable,
        str(_ROOT / "base_system" / "worker.py"),
        "--tokens", token_str,
        "--layout", "SPLIT",
    ]
    proc = subprocess.Popen(
        cmd, env=env, cwd=str(_ROOT),
        creationflags=subprocess.CREATE_NEW_CONSOLE,
    )
   
    print(f"[INFO] Base worker started (PID: {proc.pid})")
    return [proc]


def spawn_redis(batch: list[dict], num_consumers: int = 1) -> list[subprocess.Popen]:
    token_str  = ",".join(str(i["token"]) for i in batch)
    stream_key = _build_stream_key(batch)
    env        = _build_child_env(batch, "bench_redis")

    producer_cmd = [
        sys.executable,
        str(_ROOT / "redis_system" / "redis_producer.py"),
        "--tokens",     token_str,
        "--stream-key", stream_key,
    ]
    producer = subprocess.Popen(
        producer_cmd, env=env, cwd=str(_ROOT),
        creationflags=subprocess.CREATE_NEW_CONSOLE,
    )
    print(f"[INFO] Redis producer started (PID: {producer.pid}).")
    print(f"[INFO] Waiting 3s for producer to initialise stream...")
    time.sleep(3)

    consumers: list[subprocess.Popen] = []
    for n in range(1, num_consumers + 1):
        consumer_id = f"c{n}"
        consumer_cmd = [
            sys.executable,
            str(_ROOT / "redis_system" / "redis_consumer.py"),
            "--tokens",      token_str,
            "--stream-key",  stream_key,
            "--layout",      "SPLIT",
            "--consumer-id", consumer_id,
        ]
        consumer = subprocess.Popen(
            consumer_cmd, env=env, cwd=str(_ROOT),
            creationflags=subprocess.CREATE_NEW_CONSOLE,
        )
        consumers.append(consumer)
        print(f"[INFO] Redis consumer {consumer_id} started (PID: {consumer.pid}).")
        if n < num_consumers:
            time.sleep(1)
    return [producer] + consumers


STAGGER_SECONDS = 20


def launch_benchmark(batch: list[dict], mode: int, duration: int) -> None:
    asset_list = [i["key"] for i in batch]
    labels: list[str] = []

    print()
    print("=" * 60)
    print("  BENCHMARK SESSION STARTING")
    print("=" * 60)
    mode_labels = ["", "Base Only", "Redis Only", "Head-to-Head"]
    print(f"  Assets   : {', '.join(asset_list)}")
    print(f"  Mode     : {mode_labels[mode]}")
    dur_label = "Manual stop (Ctrl-C)" if duration == 0 else f"{duration}s per system"
    print(f"  Duration : {dur_label}")
    print()

    base_procs:  list[subprocess.Popen] = []
    redis_procs: list[subprocess.Popen] = []

    if mode in (1, 3):
        base_procs = spawn_base(batch)
        labels.append("bench_base")

    redis_consumers = 1
    if mode in (2, 3):
        redis_consumers = _get_int_choice(
            "[?] Number of Redis consumers to spawn: ", 1, sys.maxsize
        )
        if redis_consumers is None:
            print("[WARN] Consumer count is required. Aborting benchmark.")
            return
        if mode == 3:
            print(f"[INFO] Pausing {STAGGER_SECONDS}s before starting Redis session...")
            _interruptible_sleep(STAGGER_SECONDS)
        redis_procs = spawn_redis(batch, redis_consumers)
        labels.append("bench_redis")

    all_procs = base_procs + redis_procs
    active_sessions.append({
        "procs":  all_procs,
        "labels": labels,
        "assets": asset_list,
    })

    if duration > 0:
        try:
            if mode == 3:
                remaining_base = max(duration - STAGGER_SECONDS, 0)
                if remaining_base > 0:
                    print(f"[INFO] Both systems running — stopping Base in {remaining_base}s...")
                    _interruptible_sleep(remaining_base)
                print("[INFO] Base System duration complete — stopping Base worker...")
                _stop_all(base_procs)
                if STAGGER_SECONDS > 0:
                    print(f"[INFO] Redis System running — stopping in {STAGGER_SECONDS}s...")
                    _interruptible_sleep(STAGGER_SECONDS)
                print("[INFO] Redis System duration complete — stopping Redis...")
                _stop_all(redis_procs)
            else:
                print(f"[INFO] Running for {duration} seconds...")
                _interruptible_sleep(duration)
                _stop_all(all_procs)
        except KeyboardInterrupt:
            _stop_all(all_procs)
        print()
        print("[INFO] Benchmark session complete.")
        print("[INFO] Run bench_metrics.py to analyse results:")
        print("       python benchmarking/bench_metrics.py")
    else:
        print("[INFO] Session running. Press Ctrl-C to stop and analyse.")
        try:
            while True:
                time.sleep(1)
        except KeyboardInterrupt:
            _stop_all(all_procs)
            print()
            print("[INFO] Session stopped.")
            print("[INFO] Run:  python benchmarking/bench_metrics.py")


def _interruptible_sleep(seconds: int) -> None:
    for remaining in range(seconds, 0, -1):
        try:
            print(f"  [TIMER] {remaining:3d}s remaining...", end="\r")
            time.sleep(1)
        except KeyboardInterrupt:
            print()
            raise
    print()


def _stop_all(procs: list[subprocess.Popen]) -> None:
    print("[INFO] Stopping all benchmark processes...")
    for p in procs:
        if p.poll() is None:
            try:
                p.terminate()
                p.wait(timeout=3)
            except Exception:
                pass
    print("[INFO] All processes stopped.")


# =================================================================
# SECTION 9 — PROCESS DASHBOARD
# =================================================================

def _prune() -> None:
    global active_sessions
    active_sessions = [
        s for s in active_sessions
        if any(p.poll() is None for p in s["procs"])
    ]


def view_sessions() -> None:
    _prune()
    print()
    if not active_sessions:
        print("[INFO] No active sessions.")
        return
    for i, s in enumerate(active_sessions, 1):
        pids = [str(p.pid) for p in s["procs"]]
        print(f"  {i}. Labels: {s['labels']} | PIDs: {pids}")
        print(f"     Assets: {s['assets']}")


def close_all() -> None:
    _prune()
    if not active_sessions:
        print("[INFO] No sessions to close.")
        return
    for s in active_sessions:
        _stop_all(s["procs"])
    active_sessions.clear()
    print("[INFO] All sessions closed.")


# =================================================================
# SECTION 10 — MAIN MENU
# =================================================================

def _print_menu() -> None:
    _prune()
    print()
    print("=" * 60)
    print("         BENCHMARK LAUNCHER — V2.1")
    print("=" * 60)
    print(f"  Active sessions: {len(active_sessions)}")
    print()
    print("  1. Start New Benchmark Session")
    print("  2. View Active Sessions")
    print("  3. Close All Sessions")
    print("  4. Exit")
    print("-" * 60)


def main() -> None:
    check_venv()
    check_credentials()
    check_redis()
    master = load_instrument_master()
    print("[INFO] Setup complete.")

    while True:
        _print_menu()
        choice = _get_int_choice("[>] Select (1-4): ", 1, 4)
        if choice is None:
            _prune()
            if active_sessions:
                ans = _get_text("[?] Stop all sessions before exiting? (y/n): ")
                if ans and ans.lower() == "y":
                    close_all()
            print("[INFO] Goodbye.")
            sys.exit(0)

        if choice == 1:
            batch = build_batch(master)
            if not batch:
                continue
            mode     = select_test_mode()
            duration = select_duration()
            launch_benchmark(batch, mode, duration)

        elif choice == 2:
            view_sessions()

        elif choice == 3:
            close_all()

        elif choice == 4:
            print("[INFO] Goodbye.")
            sys.exit(0)


if __name__ == "__main__":
    main()