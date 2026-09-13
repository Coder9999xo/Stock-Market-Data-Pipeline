"""
REDIS MARKET DATA RECORDER — V2.1
redis_system/redis_launcher.py — Redis Session Control Panel

Clean production launcher. No benchmark telemetry.
Mirrors base_system/launcher.py UX exactly.

Each session spawns two processes:
  1. redis_producer.py — Arrow Trade WebSocket -> Redis Stream
  2. redis_consumer.py — Redis Stream -> Greeks CSV

Producer always starts 3 seconds before consumer to prevent
the stream-key deletion race on startup.

Prerequisites
-------------
pip install redis prompt_toolkit requests pyarrow-client
Redis running in WSL2: sudo service redis-server start

Environment variables:
  ARROW_APP_ID, ARROW_USER_ID, ARROW_PASSWORD,
  ARROW_APP_SECRET, ARROW_TOTP_SECRET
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

_HERE = Path(__file__).parent.resolve()
_ROOT = _HERE.parent   # repo root


# =================================================================
# SECTION 1 — CONSTANTS
# =================================================================

INSTRUMENT_MASTER_URL   = "https://edge.arrow.trade/all"
LOCAL_INSTRUMENT_FILE   = str(_HERE / "instruments.csv")
MAX_CONCURRENT_SESSIONS = 5
PRODUCER_HEADSTART_SECONDS = 3
SPAWN_GATE_SECONDS         = 20

# Each entry:
# {"producer": Popen, "consumers": [Popen, ...],
#  "assets": [...], "stream_key": "..."}
active_sessions: list[dict] = []


# =================================================================
# SECTION 2 — STARTUP CHECKS
# =================================================================

def check_venv() -> None:
    if sys.prefix == sys.base_prefix:
        print("[ERROR] You are not inside a virtual environment.")
        print("[INFO]  Run:  venv\\Scripts\\activate  then try again.")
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
    print("[INFO] Checking credentials... OK.")


def check_redis() -> None:
    try:
        import redis
        r = redis.Redis(host="127.0.0.1", port=6379,
                        socket_connect_timeout=3, socket_timeout=3)
        r.ping()
        print("[INFO] Redis connection... OK.")
    except Exception:
        print("[ERROR] Cannot reach Redis at 127.0.0.1:6379.")
        print("[INFO]  Start Redis in WSL2:  sudo service redis-server start")
        sys.exit(1)


# =================================================================
# SECTION 3 — INSTRUMENT MASTER LOADER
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
        print(f"[INFO] Loading instrument master...", end=" ", flush=True)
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
        response = requests.get(INSTRUMENT_MASTER_URL, timeout=15)
        response.raise_for_status()
        text   = response.text
        master = _parse_csv_rows(text)
        if not master:
            raise ValueError("No instruments found in download.")
        print(f"Done. ({len(master):,} instruments loaded)")
        try:
            with open(LOCAL_INSTRUMENT_FILE, "w", encoding="utf-8") as fh:
                fh.write(text)
        except OSError:
            pass
        return master
    except Exception as exc:
        print(f"\n[ERROR] {exc}")
        print(f"  Save instruments.csv manually to {_HERE} and retry.")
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
            print(f"[ERROR] Input must be a number between {lo} and {hi}.")
            continue
        if lo <= val <= hi:
            return val
        print(f"[ERROR] Selection out of bounds. Enter {lo}–{hi}.")


# =================================================================
# SECTION 5 — INSTRUMENT SEARCH
# =================================================================

def search_equity(master: dict) -> dict | None:
    equity_keys = [k for k, v in master.items() if v["type"] == "EQUITY"]
    completer   = WordCompleter(equity_keys, ignore_case=True, match_middle=True)
    print()
    print("[INFO] Empty entry returns to previous menu.")
    raw = _get_text("[?] Type stock name (or press Enter to skip): ", completer=completer)
    if raw is None:
        return None
    raw = raw.upper()

    if raw in master and master[raw]["type"] == "EQUITY":
        inst = master[raw]
        print(f"[ADDED] {inst['display']} (Token: {inst['token']})")
        return inst

    matches = [k for k in equity_keys if raw in k]
    if not matches:
        print(f"[WARN] No equity found matching '{raw}'.")
        return None
    if len(matches) == 1:
        inst = master[matches[0]]
        print(f"[ADDED] {inst['display']} (Token: {inst['token']})")
        return inst

    shown = matches[:10]
    print(f"[FOUND] {len(matches)} matches (showing top {len(shown)}):")
    for i, m in enumerate(shown, 1):
        print(f"  {i}. {master[m]['display']}")
    choice = _get_int_choice("[?] Pick number (or Enter to cancel): ", 1, len(shown))
    if choice is None:
        return None
    inst = master[shown[choice - 1]]
    print(f"[ADDED] {inst['display']} (Token: {inst['token']})")
    return inst


def search_derivative(master: dict, base_symbol: str) -> dict | None:
    print()
    print("  Select contract type:")
    print("  1. Futures (FUT)")
    print("  2. Call Option (CE)")
    print("  3. Put Option (PE)")
    dtype_choice = _get_int_choice("[>] Select type (1-3, or Enter to cancel): ", 1, 3)
    if dtype_choice is None:
        return None

    dtype      = {1: "FUT", 2: "CE", 3: "PE"}[dtype_choice]
    deriv_keys = [k for k, v in master.items()
                  if v["type"] == dtype and v["symbol"] == base_symbol]
    if not deriv_keys:
        print(f"[WARN] No {dtype} contracts found for {base_symbol}.")
        return None

    completer = WordCompleter(deriv_keys, ignore_case=True, match_middle=True)
    print(f"[INFO] {len(deriv_keys)} {dtype} contracts available.")
    raw = _get_text("[?] Search contract (or press Enter to cancel): ", completer=completer)
    if raw is None:
        return None

    if raw in master:
        inst = master[raw]
        print(f"[ADDED] {inst['display']}")
        return inst

    matches = [k for k in deriv_keys if raw.upper() in k.upper()]
    if not matches:
        print("[WARN] No match found.")
        return None
    if len(matches) == 1:
        inst = master[matches[0]]
        print(f"[ADDED] {inst['display']}")
        return inst

    shown = matches[:10]
    print(f"[FOUND] {len(matches)} matches (showing top {len(shown)}):")
    for i, m in enumerate(shown, 1):
        print(f"  {i}. {master[m]['display']}")
    choice = _get_int_choice("[?] Pick number (or Enter to cancel): ", 1, len(shown))
    if choice is None:
        return None
    inst = master[shown[choice - 1]]
    print(f"[ADDED] {inst['display']}")
    return inst


# =================================================================
# SECTION 6 — BATCH BUILDER
# =================================================================

def _print_batch(batch: list[dict]) -> None:
    print()
    print(f"  Current Batch: {[i['key'] for i in batch]}")


def _edit_drop_suite(batch: list[dict]) -> list[dict]:
    while True:
        if not batch:
            print("[INFO] Batch is empty.")
            return batch
        print()
        print("  Current Scratchpad Stack:")
        for i, inst in enumerate(batch, 1):
            print(f"    {i}. {inst['key']}")
        print()
        raw = _get_text(
            "[?] Enter row number to delete, type ALL to clear, "
            "or press Enter to cancel: "
        )
        if raw is None:
            return batch
        if raw.upper() == "ALL":
            batch.clear()
            print("[INFO] Batch cleared.")
            return batch
        try:
            idx = int(raw) - 1
        except ValueError:
            print("[ERROR] Enter a valid row number, ALL, or press Enter to cancel.")
            continue
        if idx < 0 or idx >= len(batch):
            print(f"[ERROR] Selection out of bounds. Enter 1–{len(batch)}.")
            continue
        removed = batch.pop(idx)
        print(f"[INFO] Removed '{removed['key']}' from batch.")
        return batch


def build_batch(master: dict) -> list[dict]:
    batch: list[dict] = []
    last_symbol: str | None = None

    while True:
        inst = search_equity(master)
        if inst is None:
            if not batch:
                print("[INFO] Empty batch dropped. Returning to menu.")
                return []
        else:
            batch.append(inst)
            last_symbol = inst["symbol"]

        while True:
            _print_batch(batch)
            print()
            print("  1. Add derivative/option linked to current stock")
            print("  2. Add a different equity stock")
            print("  3. Confirm batch and launch session")
            print("  4. Edit/Drop assets from this batch")
            print("-" * 60)
            choice = _get_int_choice("[>] Select option (1-4): ", 1, 4)

            if choice is None:
                print("[INFO] Batch entry cancelled. Returning to menu.")
                return []
            if choice == 1:
                if not last_symbol:
                    print("[WARN] No stock selected yet.")
                    continue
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
                batch = _edit_drop_suite(batch)
                if not batch:
                    print("[INFO] Batch empty. Add instruments or press Enter to cancel.")


# =================================================================
# SECTION 7 — LAYOUT SELECTION
# =================================================================

def select_layout() -> str:
    print()
    print("-" * 60)
    print("DATA STORAGE OPTIONS:")
    print("  1. Split Files  — one CSV per instrument")
    print("  2. Combined File — all instruments in one CSV")
    print("-" * 60)
    while True:
        choice = _get_int_choice("[>] Select option (1-2): ", 1, 2)
        if choice == 1:
            return "SPLIT"
        if choice == 2:
            return "COMBINED"
        print("[INFO] Defaulting to Split Files.")
        return "SPLIT"


# =================================================================
# SECTION 8 — STREAM KEY BUILDER
# =================================================================

def build_stream_key(batch: list[dict]) -> str:
    date_str     = datetime.now().strftime("%Y%m%d")
    symbols_seen = []
    for inst in batch:
        label = inst["symbol"] if inst["type"] == "EQUITY" else inst["type"]
        if label not in symbols_seen:
            symbols_seen.append(label)
    name = "_".join(symbols_seen[:4])
    return f"ticks:{name}_{date_str}"


# =================================================================
# SECTION 9 — SESSION SPAWNING
# =================================================================

def _prune_sessions() -> None:
    global active_sessions
    active_sessions = [
        s for s in active_sessions
        if s["producer"].poll() is None or any(c.poll() is None for c in s["consumers"])
    ]


def spawn_session(batch: list[dict], layout: str, num_consumers: int = 1) -> None:
    global active_sessions
    _prune_sessions()

    if len(active_sessions) >= MAX_CONCURRENT_SESSIONS:
        print(f"[WARN] Session limit reached ({MAX_CONCURRENT_SESSIONS}/{MAX_CONCURRENT_SESSIONS}).")
        print("[INFO] Close an active session first.")
        return

    token_str  = ",".join(str(i["token"]) for i in batch)
    asset_list = [i["key"] for i in batch]
    stream_key = build_stream_key(batch)

    print()
    print(f"[INFO] Stream key : {stream_key}")
    print(f"[INFO] Assets     : {', '.join(asset_list)}")
    print(f"[INFO] Layout     : {layout}")

    child_env = os.environ.copy()
    for inst in batch:
        child_env[f"ARROW_TOKEN_{inst['token']}_META"] = (
            f"{inst['symbol']}|{inst['type']}|{inst['strike']}|{inst['expiry']}"
        )

    # ── Producer first ────────────────────────────────────────────
    producer_cmd = [
        sys.executable, str(_HERE / "redis_producer.py"),
        "--tokens",     token_str,
        "--stream-key", stream_key,
    ]
    producer = subprocess.Popen(
        producer_cmd, env=child_env,
        cwd=str(_ROOT),
        creationflags=subprocess.CREATE_NEW_CONSOLE,
    )
    print(f"[INFO] Producer window opened (PID: {producer.pid}).")

    # ── Head start prevents stream-key race ──────────────────────
    print(f"[INFO] Waiting {PRODUCER_HEADSTART_SECONDS}s for producer to initialise...")
    time.sleep(PRODUCER_HEADSTART_SECONDS)

    # ── N Consumers ──────────────────────────────────────────────
    consumers: list[subprocess.Popen] = []
    for n in range(1, num_consumers + 1):
        consumer_id = f"c{n}"
        consumer_cmd = [
            sys.executable, str(_HERE / "redis_consumer.py"),
            "--tokens",      token_str,
            "--stream-key",  stream_key,
            "--layout",      layout,
            "--consumer-id", consumer_id,
        ]
        consumer = subprocess.Popen(
            consumer_cmd, env=child_env,
            cwd=str(_ROOT),
            creationflags=subprocess.CREATE_NEW_CONSOLE,
        )
        consumers.append(consumer)
        print(f"[INFO] Consumer {consumer_id} opened (PID: {consumer.pid}).")
        if n < num_consumers:
            time.sleep(1)   # brief stagger between consumer spawns

    active_sessions.append({
        "producer":   producer,
        "consumers":  consumers,
        "assets":     asset_list,
        "stream_key": stream_key,
    })

    print(f"[INFO] Active sessions: {len(active_sessions)} / {MAX_CONCURRENT_SESSIONS}")
    print()

    print("[INFO] Pausing 20 seconds to safely space out broker logins...")
    for remaining in range(SPAWN_GATE_SECONDS, 0, -1):
        try:
            print(f"  [GATE] Resuming in {remaining:2d}s... (Ctrl+C to skip)", end="\r")
            time.sleep(1)
        except KeyboardInterrupt:
            print("\n[INFO] Gate skipped.")
            break
    print()


# =================================================================
# SECTION 10 — SESSION DASHBOARD & SELECTIVE TERMINATION
# =================================================================

def _parse_kill_indices(raw: str, max_idx: int) -> list[int] | None:
    if not raw:
        return None
    parts   = raw.replace(",", " ").split()
    indices = set()
    for part in parts:
        try:
            val = int(part)
        except ValueError:
            print(f"[ERROR] '{part}' is not a valid number. Skipping.")
            continue
        if 1 <= val <= max_idx:
            indices.add(val - 1)
        else:
            print(f"[ERROR] {val} out of bounds (1-{max_idx}). Skipping.")
    return sorted(indices, reverse=True)


def view_active_sessions() -> None:
    _prune_sessions()
    print()
    if not active_sessions:
        print("[INFO] No active sessions running.")
        return

    print(f"[INFO] {len(active_sessions)} live session(s):")
    for i, s in enumerate(active_sessions, 1):
        p_status = "running" if s["producer"].poll() is None else "stopped"
        assets = ", ".join(s["assets"][:4])
        if len(s["assets"]) > 4:
            assets += f" (+{len(s['assets']) - 4} more)"
        print(f"  {i}. Stream : {s['stream_key']}")
        print(f"     Assets  : [{assets}]")
        print(f"     Producer: PID {s['producer'].pid} ({p_status})")
        for ci, c in enumerate(s["consumers"], 1):
            cs = "running" if c.poll() is None else "stopped"
            print(f"     Consumer c{ci}: PID {c.pid} ({cs})")
        print()

    raw     = _get_text(
        "[?] Enter session numbers to close (e.g. 1 or 1,2). "
        "Press Enter to leave all running: "
    )
    indices = _parse_kill_indices(raw or "", len(active_sessions))

    if indices is None or raw is None:
        print("[INFO] No changes made.")
        return
    if not indices:
        print("[WARN] No valid selections.")
        return

    print(f"[INFO] Closing {len(indices)} session(s)...")
    for idx in indices:
        s = active_sessions[idx]
        print(f"  Closing session {idx + 1} (stream: {s['stream_key']})...")
        all_procs = [("Producer", s["producer"])] + [(f"Consumer c{ci}", c) for ci, c in enumerate(s["consumers"], 1)]
        for role, proc in all_procs:
            if proc.poll() is None:
                try:
                    proc.terminate()
                    proc.wait(timeout=3)
                    print(f"    {role} PID {proc.pid} terminated.")
                except Exception as exc:
                    print(f"    [WARN] {role}: {exc}")
        active_sessions.pop(idx)
    print(f"[INFO] {len(active_sessions)} session(s) still running.")


# =================================================================
# SECTION 11 — BULK CLOSE & SAFE EXIT
# =================================================================

def close_all_sessions() -> None:
    global active_sessions
    _prune_sessions()
    if not active_sessions:
        print("[INFO] No active sessions to close.")
        return
    print(f"[INFO] Closing all {len(active_sessions)} session(s)...")
    for s in active_sessions:
        for proc in [s["producer"]] + s["consumers"]:
            if proc.poll() is None:
                try:
                    proc.terminate()
                    proc.wait(timeout=3)
                except Exception:
                    pass
    active_sessions = []
    print("[INFO] All sessions closed.")


def safe_exit() -> None:
    _prune_sessions()
    if active_sessions:
        print()
        print(f"[WARN] {len(active_sessions)} session(s) still running.")
        ans = _get_text("[?] Stop all sessions before exiting? (y/n): ")
        if ans and ans.lower() == "y":
            close_all_sessions()
        else:
            print("[INFO] Leaving sessions running. Exiting controller.")
    print("[INFO] Exiting. Goodbye.")
    sys.exit(0)


# =================================================================
# SECTION 12 — MAIN MENU
# =================================================================

def _print_menu() -> None:
    _prune_sessions()
    print()
    print("=" * 60)
    print("         REDIS MARKET DATA RECORDER — V2.1")
    print("=" * 60)
    print(f"  Live sessions: {len(active_sessions)} / {MAX_CONCURRENT_SESSIONS}")
    print()
    print("  1. Start New Tracking Session")
    print("  2. View Running Sessions")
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
        choice = _get_int_choice("[>] Select option (1-4): ", 1, 4)
        if choice is None:
            safe_exit()
            continue
        if choice == 1:
            batch = build_batch(master)
            if not batch:
                continue
            layout = select_layout()
            num_c  = _get_int_choice(
                "[?] Number of consumers to spawn: ", 1, sys.maxsize
            )
            if num_c is None:
                print("[WARN] Consumer count is required. Session not started.")
                continue
            spawn_session(batch, layout, num_c)
        elif choice == 2:
            view_active_sessions()
        elif choice == 3:
            close_all_sessions()
        elif choice == 4:
            safe_exit()


if __name__ == "__main__":
    main()