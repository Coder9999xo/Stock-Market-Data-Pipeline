# Arrow Trade Real-Time Data Pipeline & Analytics (v0.1.1)

A high-throughput, multi-threaded market data recorder built to capture live streaming data from the Arrow Trade WebSocket. Version 0.1.1 upgrades the architecture to a decoupled, multi-process framework featuring dynamic asset tracking and real-time options analytics (Black-Scholes engine).

## Architecture Layout

```text
[ Arrow Trade Instrument Master URL ]  ───┐
                                          │ (Fails over if offline)
                                          ▼
[ Local Caching: instruments.csv ] ───────┼─> [ launcher.py (Master Control Panel) ]
                                          │    - Credentials & Auto-complete Search
                                          │    - Active System PID Tracking
                                          │
                                          ▼ spawns independent windows
                                      ┌──────────────────────────────────────────────┐
                                      │ worker.py (Background Data Process Window)   │
                                      │                                              │
                                      │  [ Thread 1: Stream Receiver ]               │
                                      │         │ (Pushes real-time ticks)           │
                                      │         ▼                                    │
                                      │  [ Shared Memory Queue ]                     │
                                      │         │                                    │
                                      │         ├──> [ Thread 2: CSV File Writer ]   │
                                      │         │         │ (Updates Spot Cache)     │
                                      │         │         ▼                          │
                                      │         │      Storage: Split CSV Assets     │
                                      │         │                                    │
                                      │         └──> [ Thread 3: Quant Engine ]     │
                                      │                   │ (Solves IV & Greeks)     │
                                      │                   ▼                          │
                                      │                Storage: Option Greeks CSV    │
                                      └──────────────────────────────────────────────┘
```

* **Master Control Panel (launcher.py):** An interactive terminal interface managing workspace credentials, dynamic instrument lookups, layout configurations, and active worker console sessions.
* **Collection Worker (worker.py):** Independent background processes spawned per tracking session. Inside each worker:
* **Thread 1 (Stream Receiver):** Captures high-frequency data from the stream and pushes it immediately into an O(1) non-blocking queue.
* **Thread 2 (CSV File Writer):** Drains the queue, flushes raw tick streams directly to disk, and updates the local stock spot price cache.
* **Thread 3 (Quant Analytics Engine):** A dedicated computational thread that monitors option contracts, extracts underlying spot data, computes Implied Volatility (IV) via the Newton-Raphson method, and calculates real-time option Greeks (Delta, Gamma, Theta, Vega).

## Prerequisites & Virtual Environment

The pipeline runs on **Python 3.13** and relies on an active virtual sandbox environment containing the following dependencies:

* `pyarrow-client` (Broker Gateway SDK)
* `prompt_toolkit` (Advanced terminal completions)
* `requests` (Web client protocol handler)

The application pulls credentials directly from the system environment to maintain standard security protocols:

* `ARROW_APP_ID`
* `ARROW_APP_SECRET`
* `ARROW_USER_ID`
* `ARROW_PASSWORD`
* `ARROW_TOTP_SECRET`

## Control Panel Manual

When you execute `launcher.py`, you interact with a structured navigation terminal dashboard:

* **Instrument Master Download & Caching:**
  * At boot, the control panel automatically attempts to fetch the daily token master data file from the live API gateway.
* **Offline Fallback Engine:** 
  * If the server is unreachable or the network times out, the system automatically checks for a local fallback file named `instruments.csv` in the root folder. 
  * If found, it safely reads the local data cache so you can continue setting up batches offline without crashing.
* **Manual Download Backup (Optional / If Fetch Fails):** 
  * If the automated download fails and you do not have a local cache file, you can manually open the asset endpoint link in your browser to pull the absolute latest day sheet:
    ```text
    https://edge.arrow.trade/all
    ```
  * Save the page's exact contents as a raw data file named `instruments.csv` and drop it straight into the root project directory alongside your `launcher.py` and `worker.py` script files. 
  * The pipeline will immediately detect it and load the asset registry smoothly.

* **Option 1: Track New Stocks / Options**
  1. *Stock Search:* Type a trading symbol (e.g., `RELIANCE`). The interface provides dynamic auto-complete matches as you type.
  2. *Derivative Routine:* Choose to add a derivative (Futures, CE, or PE). The terminal filters and displays available contract expiries and strikes for that selected underlying asset.
  3. *Storage Layout Selection:*
     * *Split Files:* Stores separate, distinct files per asset (e.g., `RELIANCE_equity.csv` and `RELIANCE_CE_1200_FnO.csv`).
     * *Combined File:* Aggregates all selected instruments inside a single time-stamped tracker sheet.
  4. *Launch:* Spawns a dedicated operating system console process running the background recording loop. A mandatory 20-second cooldown gate ensures broker connection safety limits are respected.

* **Option 2: View Running Tracking Windows**
  * Prints a diagnostic list of all active database collection windows alongside their active system Process IDs (PIDs).

* **Option 3: Close All Tracking Windows**
  * Triggers an immediate kill-switch that sends standard termination signals to all active background data engines, disconnecting streaming instances and slamming the consoles closed.

* **Option 4: Exit**
  * An interactive safeguard step. 
  * If background workers are still logging metrics, the tool requests confirmation whether to terminate the background processes or leave them running detached before stopping the master control console.

## Production Operational Blueprint

### Step 1: Navigate and Activate Sandbox
Open your terminal screen and steer into your root pipeline folder, then turn on the virtual environment:
```bash
cd /path/to/your/arrow_pipeline
# On Windows:
venv\Scripts\activate
# On Mac/Linux:
source venv/bin/activate
```

### Step 2: Set the Production Keys
Load your valid broker credentials directly into your environmental workspace session:
```bash
# Windows
set ARROW_APP_ID=your_app_id
set ARROW_APP_SECRET=your_app_secret
set ARROW_USER_ID=your_user_id
set ARROW_PASSWORD=your_password
set ARROW_TOTP_SECRET=your_totp_secret

# Mac/Linux
export ARROW_APP_ID="your_app_id"
export ARROW_APP_SECRET="your_app_secret"
export ARROW_USER_ID="your_user_id"
export ARROW_PASSWORD="your_password"
export ARROW_TOTP_SECRET="your_totp_secret"
```

### Step 3: (Optional Backup) Place Master File Manually
If you are working offline or hit a gateway timeout error, open https://edge.arrow.trade/all in your browser, save its content exactly as `instruments.csv`, and drop it directly into your root workspace folder.

Verify that your file is placed correctly before starting:
```text
Verify file exists: /path/to/your/arrow_pipeline/instruments.csv
```

### Step 4: Run the Master Interface
Launch the interactive environment:
```bash
python launcher.py
```

### Step 5: System Shutdown
To close down safely, run **Option 3** from the main menu to shut down data workers cleanly, followed by **Option 4** to exit the control platform.

Alternatively, you can shut down workers manually at any time by navigating to their individual popped-up terminal windows and pressing **`Ctrl + C`** exactly once. Allow 2-3 seconds for the queues to drain safely to disk before closing the window.
