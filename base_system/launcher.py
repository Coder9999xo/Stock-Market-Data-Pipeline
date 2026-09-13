"""
MARKET DATA RECORDER — V2.1 — Base System (In-Process Queue Architecture)
base_system/launcher.py — Master Control Panel

V2.0 Updates:
-------------
- Unified search bar entry point for equity and derivatives.
- Improved batch handling and interactive drop/edit suite.
- Clean process separation and safe terminal session closing.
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

# active_processes tracks dict elements: {"process": Popen, "assets": list[str]}
active_processes: list[dict] = []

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
# SECTION 4 — INTERACTIVE SEARCH UTILITIES
# =================================================================
def search_equity(master: dict) -> dict | None:
    equity_keys = [k for k, v in master.items() if v["type"] == "EQUITY"]
    completer   = WordCompleter(equity_keys, ignore_case=True, match_middle=True)
    print()
    try:
        raw = prompt("[?] Type stock name (or press Enter to skip): ", completer=completer).strip().upper()
    except (KeyboardInterrupt, EOFError):
        return None
    if not raw: 
        return None
    if raw in master and master[raw]["type"] == "EQUITY":
        return master[raw]
    matches = [k for k in equity_keys if raw in k]
    if not matches:
        print("[WARN] No matching stocks found.")
        return None
    if len(matches) == 1: 
        return master[matches[0]]
    
    print(f"[FOUND] {len(matches)} matches (Showing top 10):")
    for i, m in enumerate(matches[:10], 1):
        print(f"  {i}. {master[m]['display']}")
    try:
        choice_str = input("[?] Pick number: ").strip()
        if not choice_str:
            return None
        choice = int(choice_str) - 1
        if 0 <= choice < min(len(matches), 10):
            return master[matches[choice]]
        print("[ERROR] Selection out of bounds.")
        return None
    except (ValueError, IndexError):
        print("[ERROR] Invalid selection input.")
        return None

def search_derivative(master: dict, base_symbol: str) -> dict | None:
    print("\n  Select contract type:\n  1. Futures (FUT)\n  2. Call Option (CE)\n  3. Put Option (PE)")
    try:
        choice = input("[>] Select type (1-3): ").strip()
    except (KeyboardInterrupt, EOFError): 
        return None
    if not choice:
        return None
    dtype = {"1": "FUT", "2": "CE", "3": "PE"}.get(choice)
    if not dtype:
        print("[ERROR] Invalid contract type chosen.")
        return None

    deriv_keys = [k for k, v in master.items() if v["type"] == dtype and v["symbol"] == base_symbol]
    if not deriv_keys:
        print(f"[WARN] No derivative contracts found matching {base_symbol} under type {dtype}.")
        return None

    completer = WordCompleter(deriv_keys, ignore_case=True, match_middle=True)
    try:
        raw = prompt("[?] Search contract parameters: ", completer=completer).strip()
    except (KeyboardInterrupt, EOFError): 
        return None
    if not raw:
        return None

    if raw in master: 
        return master[raw]
    matches = [k for k in deriv_keys if raw.upper() in k.upper()]
    if not matches:
        print("[WARN] No matched contract string found.")
        return None
    if len(matches) == 1: 
        return master[matches[0]]

    print(f"[FOUND] {len(matches)} matches:")
    for i, m in enumerate(matches[:10], 1):
        print(f"  {i}. {master[m]['display']}")
    try:
        choice_str = input("[?] Pick number: ").strip()
        if not choice_str:
            return None
        choice = int(choice_str) - 1
        if 0 <= choice < min(len(matches), 10):
            return master[matches[choice]]
        print("[ERROR] Selection out of bounds.")
        return None
    except (ValueError, IndexError): 
        print("[ERROR] Invalid numeric selection input.")
        return None

# =================================================================
# SECTION 5 — INTERACTIVE BATCH BUILDER
# =================================================================
def build_batch(master: dict) -> list[dict]:
    batch: list[dict] = []
    last_symbol: str | None = None
    
    print("\n[INFO] Starting batch sequence. Empty entries return to sub-menus.")
    
    while True:
        # If scratchpad is empty, we present the unified entry search bar gate
        if not batch:
            equity_keys = [k for k, v in master.items() if v["type"] == "EQUITY"]
            completer   = WordCompleter(equity_keys, ignore_case=True, match_middle=True)
            print()
            try:
                raw = prompt("[?] Type stock name (or press Enter for advanced route options): ", completer=completer).strip().upper()
            except (KeyboardInterrupt, EOFError):
                return []
            
            # User pressed Enter on blank field -> Route Choice Fork appears
            if not raw:
                print("\nCONFIGURATION ROUTE:")
                print("  1. Search Equity Asset")
                print("  2. Search Derivative/Option Contract")
                try:
                    route_choice = input("[>] Select option (1-2 or press Enter to return to main dashboard): ").strip()
                except (KeyboardInterrupt, EOFError):
                    return []
                    
                # Hitting Enter on blank line here returns to main dashboard menu
                if not route_choice:
                    print("[INFO] Returning to main menu dashboard.")
                    return []
                    
                if route_choice == "1":
                    inst = search_equity(master)
                    if inst:
                        batch.append(inst)
                        last_symbol = inst["symbol"]
                        print(f"[ADDED] {inst['display']} locked into session cache.")
                elif route_choice == "2":
                    try:
                        base_sym = input("[?] Enter underlying base stock symbol (e.g., RELIANCE): ").strip().upper()
                    except (KeyboardInterrupt, EOFError):
                        continue
                    if not base_sym:
                        continue
                    deriv = search_derivative(master, base_sym)
                    if deriv:
                        batch.append(deriv)
                        last_symbol = deriv["symbol"]
                        print(f"[ADDED] {deriv['display']} packed successfully.")
                else:
                    print("[ERROR] Input value choice option must map between numbers 1 and 2.")
                continue

            # If user typed directly into the unified bar, handle equity selection
            if raw in master and master[raw]["type"] == "EQUITY":
                inst = master[raw]
                batch.append(inst)
                last_symbol = inst["symbol"]
                print(f"[ADDED] {inst['display']} locked into session cache.")
            else:
                matches = [k for k in equity_keys if raw in k]
                if not matches:
                    print("[WARN] No matching stocks found.")
                    continue
                if len(matches) == 1:
                    inst = master[matches[0]]
                    batch.append(inst)
                    last_symbol = inst["symbol"]
                    print(f"[ADDED] {inst['display']} locked into session cache.")
                else:
                    print(f"[FOUND] {len(matches)} matches (Showing top 10):")
                    for i, m in enumerate(matches[:10], 1):
                        print(f"  {i}. {master[m]['display']}")
                    try:
                        choice_str = input("[?] Pick number (or press Enter to cancel): ").strip()
                        if not choice_str:
                            continue
                        choice = int(choice_str) - 1
                        if 0 <= choice < min(len(matches), 10):
                            inst = master[matches[choice]]
                            batch.append(inst)
                            last_symbol = inst["symbol"]
                            print(f"[ADDED] {inst['display']} locked into session cache.")
                        else:
                            print("[ERROR] Selection out of bounds.")
                    except (ValueError, IndexError):
                        print("[ERROR] Invalid selection input.")
        
        # If elements exist inside the scratchpad, display the full Batch Management Suite
        if batch:
            while True:
                print(f"\nCurrent Active Batch: {[i['key'] for i in batch]}")
                print("1. Add derivative/option linked to current stock")
                print("2. Add a different equity stock asset")
                print("3. Confirm batch and launch workspace window")
                print("4. Edit/Drop assets from this batch")
                try:
                    next_choice = input("[>] Select option (1-4 or press Enter to cancel and return to main menu): ").strip()
                except (KeyboardInterrupt, EOFError):
                    return []

                # FIX FIXED: Pressing Enter on a blank line here now breaks and returns you cleanly to the dashboard
                if not next_choice:
                    print("[INFO] Batch entry cancelled. Returning to menu.")
                    return []

                if next_choice == "1":
                    if not last_symbol:
                        try:
                            last_symbol = input("[?] Enter underlying base stock symbol: ").strip().upper()
                        except (KeyboardInterrupt, EOFError):
                            break
                        if not last_symbol:
                            break
                    deriv = search_derivative(master, last_symbol)
                    if deriv:
                        if deriv not in batch:
                            batch.append(deriv)
                            print(f"[ADDED] {deriv['display']} packed successfully.")
                        else:
                            print("[WARN] Target contract asset already exists in tracking queue.")
                
                elif next_choice == "2":
                    inst = search_equity(master)
                    if inst:
                        if inst not in batch:
                            batch.append(inst)
                            last_symbol = inst["symbol"]
                            print(f"[ADDED] {inst['display']} locked into session cache.")
                        else:
                            print("[WARN] Target asset already exists in tracking queue.")
                    break 
                
                elif next_choice == "3":
                    return batch
                
                elif next_choice == "4":
                    print("\nCurrent Scratchpad Stack:")
                    for idx, item in enumerate(batch, 1):
                        print(f"  {idx}. {item['display']}")
                    try:
                        edit_input = input("\n[?] Enter row number to delete, type 'ALL' to clear batch, or press Enter to cancel: ").strip()
                    except (KeyboardInterrupt, EOFError):
                        break
                        
                    if not edit_input:
                        break
                        
                    if edit_input.upper() == "ALL":
                        batch = []
                        last_symbol = None
                        print("[INFO] Batch completely cleared.")
                        break 
                    
                    try:
                        del_idx = int(edit_input) - 1
                        if 0 <= del_idx < len(batch):
                            removed_item = batch.pop(del_idx)
                            print(f"[INFO] Removed {removed_item['display']} from current batch configuration.")
                            if batch:
                                last_symbol = batch[-1]["symbol"]
                            else:
                                last_symbol = None
                                break
                        else:
                            print("[ERROR] Row index out of bounds.")
                    except ValueError:
                        print("[ERROR] Input must be a valid list row index number or 'ALL'.")
                else:
                    print("[ERROR] Command unrecognized. Input number 1 to 4.")
                    
def select_layout() -> str:
    print("\nDATA STORAGE OPTIONS:\n1. Split Files\n2. Combined File")
    while True:
        choice = input("[>] Select option (1-2): ").strip()
        if choice == "1": return "SPLIT"
        if choice == "2": return "COMBINED"

# =================================================================
# SECTION 6 — WORKER SPAWNING (TRACKS PROCESSES & SYMBOLS)
# =================================================================
def prune_workers() -> None:
    global active_processes
    active_processes = [p for p in active_processes if p["process"].poll() is None]

def spawn_worker(batch: list[dict], layout: str) -> None:
    global active_processes
    prune_workers()

    if len(active_processes) >= MAX_CONCURRENT_WORKERS:
        print(f"[WARN] Workspace limit hit ({len(active_processes)}/{MAX_CONCURRENT_WORKERS}). Terminate an active process node first.")
        return

    token_str = ",".join(str(i["token"]) for i in batch)
    child_env = os.environ.copy()
    
    session_assets = []
    for inst in batch:
        child_env[f"ARROW_TOKEN_{inst['token']}_META"] = f"{inst['symbol']}|{inst['type']}|{inst['strike']}|{inst['expiry']}"
        if inst["type"] == "EQUITY":
            session_assets.append(inst["symbol"])
        else:
            session_assets.append(f"{inst['symbol']} {inst['type']}")

    worker_cmd = [sys.executable, "worker.py", "--tokens", token_str, "--layout", layout]
    
    try:
        process = subprocess.Popen(
            worker_cmd,
            env=child_env,
            creationflags=subprocess.CREATE_NEW_CONSOLE
        )
        active_processes.append({"process": process, "assets": session_assets})
        print(f"[INFO] New tracking terminal window spawned (PID: {process.pid}).")
    except Exception as exc:
        print(f"[ERROR] Engine process failed to initialize: {exc}")
        return

    for remaining in range(SPAWN_GATE_SECONDS, 0, -1):
        try:
            print(f"  [GATE] Resuming menu session in {remaining:2d}s... (Ctrl+C to bypass)", end="\r")
            time.sleep(1)
        except KeyboardInterrupt:
            print("\n[INFO] Safe interface cooldown gateway bypassed.")
            break

# =================================================================
# SECTION 7 — PROCESS MANAGEMENT (SELECTIVE MONITORING)
# =================================================================
def view_active_workers() -> None:
    global active_processes
    prune_workers()
    if not active_processes:
        print("[INFO] No external active pipeline streams tracked currently.")
        return

    print(f"[INFO] {len(active_processes)} live processing pipeline session(s) detected:")
    for i, p_info in enumerate(active_processes, 1):
        pid = p_info["process"].pid
        assets_str = ", ".join(p_info["assets"][:4])
        if len(p_info["assets"]) > 4:
            assets_str += "..."
        print(f"  {i}. Window — System PID: {pid:<6} | Assets: [{assets_str}]")

    print()
    try:
        selection_input = input("[?] Enter row numbers to close (e.g., 1 or 1,2 or 1 2). Press Enter to leave all running: ").strip()
    except (KeyboardInterrupt, EOFError):
        print("\n[INFO] Selection canceled.")
        return

    if not selection_input:
        return

    normalized_input = selection_input.replace(",", " ")
    parts = normalized_input.split()

    target_indices = []
    for p in parts:
        try:
            idx = int(p) - 1
            if idx < 0 or idx >= len(active_processes):
                print(f"[ERROR] Row selection '{p}' is out of range. Action aborted.")
                return
            target_indices.append(idx)
        except ValueError:
            print(f"[ERROR] '{p}' is not a valid numeric selection. Action aborted.")
            return

    target_indices = sorted(list(set(target_indices)), reverse=True)

    print(f"[INFO] Processing selective closure on {len(target_indices)} window(s)...")
    for idx in target_indices:
        p_info = active_processes[idx]
        proc = p_info["process"]
        try:
            print(f"  Terminating session node {idx + 1} (PID: {proc.pid})...", end=" ", flush=True)
            proc.terminate()
            proc.wait(timeout=1)
            print("Done.")
        except Exception:
            print("Failed.")
        active_processes.pop(idx)

def close_all_workers() -> None:
    global active_processes
    prune_workers()
    if not active_processes:
        print("[INFO] Clean stack. No processes running to terminate.")
        return

    print(f"[INFO] Disconnecting and halting {len(active_processes)} live engine instances...")
    for p_info in active_processes:
        proc = p_info["process"]
        try:
            proc.terminate() 
            proc.wait(timeout=1)
        except Exception:
            pass
    active_processes = []
    print("[INFO] Running background processing consoles shut down completely.")

def safe_exit() -> None:
    prune_workers()
    if active_processes:
        print(f"\n[WARN] Operational Hazard: {len(active_processes)} tracking streams remain active.")
        ans = input("[?] Disconnect all background metrics processes cleanly before structural exit? (y/n): ").strip().lower()
        if ans == 'y':
            close_all_workers()
        else:
            print("[INFO] Leaving terminal worker screens running detached from main dashboard.")
    print("Exiting controller loop interface.")
    sys.exit(0)

# =================================================================
# SECTION 8 — MAIN MENU HUB
# =================================================================
def print_menu() -> None:
    prune_workers()
    print("\n" + "="*60 + "\n         MARKET DATA RECORDER — V2.1\n" + "="*60)
    print(f"  Live console connections: {len(active_processes)} / {MAX_CONCURRENT_WORKERS}\n")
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
            if batch: 
                spawn_worker(batch, select_layout())
        elif choice == "2": 
            view_active_workers()
        elif choice == "3": 
            close_all_workers()
        elif choice == "4": 
            safe_exit()
        else:
            print("[ERROR] Input value choice option must map between numbers 1 and 4.")

if __name__ == "__main__":
    main()