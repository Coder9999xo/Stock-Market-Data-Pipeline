"""
MARKET DATA RECORDER — V0.1
launcher.py — Master Control Panel (Fixed Process Management)
"""

import csv
import io
import os
import subprocess
import sys
import time
import requests
from prompt_toolkit import prompt
from prompt_toolkit.completion import WordCompleter

# =================================================================
# SECTION 1 — CONSTANTS
# =================================================================

INSTRUMENT_MASTER_URL  = "https://edge.arrow.trade/all"
LOCAL_INSTRUMENT_FILE  = "instruments.csv"   
MAX_CONCURRENT_WORKERS = 5
SPAWN_GATE_SECONDS     = 20

# Tracking Popen instances directly
active_processes: list[subprocess.Popen] = []

# =================================================================
# SECTION 2 — STARTUP CHECKS
# =================================================================

def check_venv() -> None:
    if sys.prefix == sys.base_prefix:
        print("[ERROR] You are not inside a virtual environment.")
        print("[INFO]  Run:  venv\\Scripts\\activate  then try again.")
        sys.exit(1)

def check_credentials() -> None:
    required = ["ARROW_APP_ID", "ARROW_USER_ID", "ARROW_PASSWORD", "ARROW_APP_SECRET", "ARROW_TOTP_SECRET"]
    missing = [k for k in required if not os.environ.get(k)]
    if missing:
        print(f"[ERROR] Missing credentials: {', '.join(missing)}")
        print("[INFO]  Set them in your terminal before running launcher.py")
        sys.exit(1)
    print("[INFO] Checking credentials... OK.")

# =================================================================
# SECTION 3 — INSTRUMENT MASTER LOADER
# =================================================================

def _parse_csv_rows(text: str) -> dict:
    master: dict = {}
    reader = csv.DictReader(io.StringIO(text))
    for row in reader:
        try:
            token      = int(row["Token"])
            symbol     = row["Symbol"].strip()
            segment    = row["Segment"].strip()
            opt_type   = row["OptionType"].strip()
            strike     = row["StrikePrice"].strip()
            expiry     = row["Expiry"].strip()
            trading_sym = row["TradingSymbol"].strip()

            if not symbol or not token:
                continue

            if segment == "CM":
                itype = "EQUITY"
                key   = symbol
                display = f"{symbol} (Equity)"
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
                "token":        token,
                "type":         itype,
                "symbol":       symbol,
                "strike":       strike,
                "expiry":       expiry,
                "trading_sym":  trading_sym,
                "display":      display,
                "key":          key,
            }
        except (KeyError, ValueError):
            continue
    return master

def load_instrument_master() -> dict:
    if os.path.exists(LOCAL_INSTRUMENT_FILE):
        print(f"[INFO] Loading instrument master from {LOCAL_INSTRUMENT_FILE}...", end=" ", flush=True)
        try:
            with open(LOCAL_INSTRUMENT_FILE, encoding="utf-8") as fh:
                text = fh.read()
            master = _parse_csv_rows(text)
            if master:
                print(f"Done. ({len(master):,} instruments loaded from local file)")
                return master
        except Exception as exc:
            print(f"\n[WARN] Could not read local file: {exc}")

    print("[INFO] Downloading today's token list from Arrow Trade...", end=" ", flush=True)
    try:
        response = requests.get(INSTRUMENT_MASTER_URL, timeout=15)
        response.raise_for_status()
        text = response.text
        master = _parse_csv_rows(text)
        if not master:
            raise ValueError("Download missing payload.")
        print(f"Done. ({len(master):,} instruments loaded from live download)")
        try:
            with open(LOCAL_INSTRUMENT_FILE, "w", encoding="utf-8") as fh:
                fh.write(text)
        except OSError:
            pass
        return master
    except Exception as exc:
        print(f"\n[ERROR] Failed to fetch daily instrument master: {exc}")
        sys.exit(1)

# =================================================================
# SECTION 4 — INTERACTIVE SEARCH & BATCH BUILDER
# =================================================================

def search_equity(master: dict) -> dict | None:
    equity_keys = [k for k, v in master.items() if v["type"] == "EQUITY"]
    completer   = WordCompleter(equity_keys, ignore_case=True, match_middle=True)
    print()
    try:
        raw = prompt("[?] Type stock name: ", completer=completer).strip().upper()
    except (KeyboardInterrupt, EOFError):
        return None
    if not raw: return None
    if raw in master and master[raw]["type"] == "EQUITY":
        return master[raw]
    matches = [k for k in equity_keys if raw in k]
    if not matches: return None
    if len(matches) == 1: return master[matches[0]]
    print(f"[FOUND] {len(matches)} matches (Showing top 10):")
    for i, m in enumerate(matches[:10], 1):
        print(f"  {i}. {master[m]['display']}")
    try:
        choice = int(input("[?] Pick number: ").strip()) - 1
        return master[matches[choice]]
    except (ValueError, IndexError):
        return None

def search_derivative(master: dict, base_symbol: str) -> dict | None:
    print("\n  Select contract type:\n  1. Futures (FUT)\n  2. Call Option (CE)\n  3. Put Option (PE)")
    try:
        choice = input("[>] Select type (1-3): ").strip()
    except (KeyboardInterrupt, EOFError): return None
    dtype = {"1": "FUT", "2": "CE", "3": "PE"}.get(choice)
    if not dtype: return None

    deriv_keys = [k for k, v in master.items() if v["type"] == dtype and v["symbol"] == base_symbol]
    if not deriv_keys: return None

    completer = WordCompleter(deriv_keys, ignore_case=True, match_middle=True)
    try:
        raw = prompt("[?] Search contract: ", completer=completer).strip()
    except (KeyboardInterrupt, EOFError): return None

    if raw in master: return master[raw]
    matches = [k for k in deriv_keys if raw.upper() in k.upper()]
    if not matches: return None
    if len(matches) == 1: return master[matches[0]]

    print(f"[FOUND] {len(matches)} matches:")
    for i, m in enumerate(matches[:10], 1):
        print(f"  {i}. {master[m]['display']}")
    try:
        choice = int(input("[?] Pick number: ").strip()) - 1
        return master[matches[choice]]
    except (ValueError, IndexError): return None

def build_batch(master: dict) -> list[dict]:
    batch: list[dict] = []
    last_symbol: str | None = None
    while True:
        inst = search_equity(master)
        if not inst: continue
        batch.append(inst)
        last_symbol = inst["symbol"]
        while True:
            print(f"\nCurrent batch: {[i['key'] for i in batch]}\n1. Add derivative\n2. Add different stock\n3. Done — launch")
            try:
                next_choice = input("[>] Select option (1-3): ").strip()
            except (KeyboardInterrupt, EOFError): return batch
            if next_choice == "1" and last_symbol:
                deriv = search_derivative(master, last_symbol)
                if deriv: batch.append(deriv)
            elif next_choice == "2": break
            elif next_choice == "3": return batch

def select_layout() -> str:
    print("\nDATA STORAGE OPTIONS:\n1. Split Files\n2. Combined File")
    while True:
        choice = input("[>] Select option (1-2): ").strip()
        if choice == "1": return "SPLIT"
        if choice == "2": return "COMBINED"

# =================================================================
# SECTION 6 — WORKER SPAWNING (FIXED FOR WINDOW TRACKING & KILL)
# =================================================================

def prune_workers() -> None:
    global active_processes
    # Clean up tracking list based on active window states
    active_processes = [p for p in active_processes if p.poll() is None]

def spawn_worker(batch: list[dict], layout: str) -> None:
    global active_processes
    prune_workers()

    if len(active_processes) >= MAX_CONCURRENT_WORKERS:
        print(f"[WARN] Limit reached ({len(active_processes)}/{MAX_CONCURRENT_WORKERS}). Close a window first.")
        return

    token_str = ",".join(str(i["token"]) for i in batch)
    child_env = os.environ.copy()
    for inst in batch:
        child_env[f"ARROW_TOKEN_{inst['token']}_META"] = f"{inst['symbol']}|{inst['type']}|{inst['strike']}|{inst['expiry']}"

    # FIXED: Run python execution direct, letting Windows command handle creation via standard creation flags
    # This ties the process directly to our Popen tracker object!
    worker_cmd = [sys.executable, "worker.py", "--tokens", token_str, "--layout", layout]
    
    process = subprocess.Popen(
        worker_cmd,
        env=child_env,
        creationflags=subprocess.CREATE_NEW_CONSOLE
    )
    active_processes.append(process)

    print(f"[INFO] New terminal tracking window opened directly (PID: {process.pid}).")
    print(f"[INFO] Active sessions: {len(active_processes)} / {MAX_CONCURRENT_WORKERS}\n")

    for remaining in range(SPAWN_GATE_SECONDS, 0, -1):
        try:
            print(f"  [GATE] Resuming in {remaining:2d}s... (Ctrl+C to skip)", end="\r")
            time.sleep(1)
        except KeyboardInterrupt:
            print("\n[INFO] Gate skipped.")
            break

# =================================================================
# SECTION 7 — PROCESS MANAGEMENT (FIXED CLOSES & FORCE EXITS)
# =================================================================

def view_active_workers() -> None:
    prune_workers()
    if not active_processes:
        print("[INFO] No active tracking windows running.")
    else:
        print(f"[INFO] {len(active_processes)} active tracking window(s):")
        for i, p in enumerate(active_processes, 1):
            print(f"  {i}. Tracking Process Windows — System PID: {p.pid}")

def close_all_workers() -> None:
    global active_processes
    prune_workers()
    if not active_processes:
        print("[INFO] No active windows to close.")
        return

    print(f"[INFO] Killing {len(active_processes)} tracking window(s)...")
    for p in active_processes:
        try:
            # FIXED: Because process is bound explicitly, terminate completely stops background processes
            p.terminate() 
            p.wait(timeout=1)
        except Exception:
            pass
    active_processes = []
    print("[INFO] All background windows force stopped completely.")

def safe_exit() -> None:
    prune_workers()
    if active_processes:
        print(f"\n[WARN] There are currently {len(active_processes)} background streams running.")
        ans = input("[?] Would you like to stop all active tracking sessions before exiting? (y/n): ").strip().lower()
        if ans == 'y':
            close_all_workers()
        else:
            print("[INFO] Leaving background workers detached. Exiting controller.")
    else:
        print("[INFO] No workers active.")
    print("Exiting. Goodbye.")
    sys.exit(0)

# =================================================================
# SECTION 8 — MAIN MENU
# =================================================================

def print_menu() -> None:
    prune_workers()
    print("\n" + "="*60 + "\n         MARKET DATA RECORDER — V0.1\n" + "="*60)
    print(f"  Active tracking windows: {len(active_processes)} / {MAX_CONCURRENT_WORKERS}\n")
    print("  1. Track New Stocks / Options\n  2. View Running Tracking Windows\n  3. Close All Tracking Windows\n  4. Exit\n" + "-"*60)

def main() -> None:
    check_venv()
    check_credentials()
    master = load_instrument_master()
    while True:
        print_menu()
        try:
            choice = input("[>] Select option (1-4): ").strip()
        except (KeyboardInterrupt, EOFError):
            safe_exit()
        if choice == "1":
            batch = build_batch(master)
            if batch: spawn_worker(batch, select_layout())
        elif choice == "2": view_active_workers()
        elif choice == "3": close_all_workers()
        elif choice == "4": safe_exit()

if __name__ == "__main__":
    main()