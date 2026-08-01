
# Arrow Trade Real-Time Data Pipeline & Analytics (v2.0)

A high-throughput, multi-threaded market data ingestion, queuing, and quant analytics engine built to capture, process, and analyze live streaming data from the Arrow Trade WebSocket API.

Version 2.0 introduces an enterprise-grade **Redis Stream Architecture**, a dedicated **Head-to-Head Benchmarking Suite** with microsecond-level telemetry, standardized Rupee price representation across all outputs, and automated post-run data cleaning.

---

## Architecture Layout

```text
                                [ Arrow Trade API Gateway ]
                                             │
                                             ▼
                                [ Live Instrument Master ]
                                             │
                       ┌─────────────────────┴─────────────────────┐
                       │                                           │
                       ▼                                           ▼
             (Automated Pull)                             (Manual Fallback)
          instruments.csv (Local Cache) <─────────── [https://edge.arrow.trade/all]
                       │
      ┌────────────────┴───────────────────────────┬──────────────────────────────────────────┐
      │                                            │                                          │
      ▼                                            ▼                                          ▼
[ Base System Launcher ]               [ Redis System Launcher ]                   [ Benchmark Launcher ]
  (base_system/launcher.py)              (redis_system/redis_launcher.py)            (benchmarking/bench_launcher.py)
      │                                            │                                          │
      ▼ Spawns                                     ▼ Spawns                                   ▼ Spawns
┌──────────────────────────────┐             ┌──────────────────────────────┐           ┌──────────────────────────────┐
│ worker.py                    │             │ redis_producer.py            │           │ Head-to-Head Execution       │
│  ├── Thread 1: Stream Engine │             │  └── WebSocket Ingestion     │           │  ├── Spawns Base System      │
│  ├── Shared Memory Queue     │             │  └── XADD Pipeline Batching  │           │  ├── 20s Staggered Delay     │
│  ├── Thread 2: Raw CSV Write │             └──────────────┬───────────────┘           │  └── Spawns Redis System     │
│  └── Thread 3: Quant Engine  │                            │ Redis Stream              └──────────────┬───────────────┘
│       (BS IV & Option Greeks)│                            ▼                                         │ Writes
└──────────────────────────────┘             ┌──────────────────────────────┐                         ▼
                                             │ redis_consumer.py            │              [ Telemetry Raw CSVs ]
                                             │  ├── XREADGROUP Consumer     │                         │
                                             │  ├── In-Memory Spot Cache    │                         ▼
                                             │  └── Quant Analytics Engine  │              [ bench_metrics.py ]
                                             │       (BS IV & Option Greeks)│               ├── Side-by-Side Comparison
                                             └──────────────────────────────┘               ├── Latency & TPS Analysis
                                                                                            └── Telemetry Scrubbing

```

---

## Architecture Overview: Base vs. Redis System

The pipeline offers two distinct processing architectures depending on performance requirements and deployment environments:

### 1. Base System (In-Process Queue Architecture)

* **Launcher:** `base_system/launcher.py` | **Worker:** `base_system/worker.py`
* **Mechanism:** Single OS process per batch utilizing Python's native thread-safe `queue.Queue` for inter-thread communication.
* **Thread Structure:**
* **Thread 1 (Receiver):** Ingests raw WebSocket ticks and pushes them into an $O(1)$ non-blocking queue.
* **Thread 2 (CSV Writer):** Drains the queue in batches (every 50 ticks) and writes raw tick data to disk while updating an in-memory equity spot price cache.
* **Thread 3 (Quant Analytics Engine):** Consumes option ticks from the queue, pulls current underlying spot prices from the spot cache, solves Implied Volatility (IV) via the Newton-Raphson method, and calculates option Greeks (Delta, Gamma, Theta, Vega).



### 2. Redis System (Decoupled Message Broker Architecture)

* **Launcher:** `redis_system/redis_launcher.py` | **Producer:** `redis_system/redis_producer.py` | **Consumer:** `redis_system/redis_consumer.py`
* **Mechanism:** Fully decoupled process architecture utilizing **Redis Streams (`XADD` / `XREADGROUP`)** to separate data ingestion from analytical computation.
* **Process Structure:**
* **Producer (`redis_producer.py`):** Captures WebSocket market ticks and publishes them into a Redis Stream via pipeline batching (`BATCH_SIZE = 10` or `FLUSH_INTERVAL_SECONDS = 0.05`).
* **Consumer (`redis_consumer.py`):** Consumes stream entries via consumer groups (`XREADGROUP`), updates the local spot cache, executes the Black-Scholes engine for options analytics, writes output CSVs, and acknowledges entries via `XACK`.



---

## Prerequisites & Environment Setup

### Software Requirements

* **Python 3.13+**
* **Redis Server (v6.0+)**: Required for Redis System and Benchmarking Suite.
* *Linux / WSL2 Startup Command:* `sudo service redis-server start`



### Dependencies Installation

All core libraries (`pyarrow-client`, `prompt_toolkit`, `requests`, `redis`) are listed in `requirements.txt`. Install them directly into your virtual environment:

```bash
pip install -r requirements.txt

```

### Environment Variables

The application requires valid Arrow Trade credentials injected into system environment variables prior to launch:

```bash
# Linux / macOS
export ARROW_APP_ID="your_app_id"
export ARROW_APP_SECRET="your_app_secret"
export ARROW_USER_ID="your_user_id"
export ARROW_PASSWORD="your_password"
export ARROW_TOTP_SECRET="your_totp_secret"

# Windows (Command Prompt)
set ARROW_APP_ID=your_app_id
set ARROW_APP_SECRET=your_app_secret
set ARROW_USER_ID=your_user_id
set ARROW_PASSWORD=your_password
set ARROW_TOTP_SECRET=your_totp_secret

```

---

## Daily Instrument Token Management

The broker updates its token master file every morning before market open to reflect new option strikes, contract expiries, and daily token ID reassignments.

### Daily Cleanup Requirement

Because the application caches token metadata locally to optimize startup time, **you must delete the `instruments.csv` file from your project folder before the start of each trading day**.

```bash
# Remove cached token sheet
rm instruments.csv

```

If `instruments.csv` is not deleted, the system will load stale token mappings from disk, leading to missing options analytics or misaligned strike calculations.

### Automated Pull vs. Manual Download

* **Automated Pull:** At boot, all launchers attempt to download the latest instrument file automatically from `https://edge.arrow.trade/all`.
* **Manual Download Backup:** If the automated download fails due to network or gateway issues, manually download the file by visiting `https://edge.arrow.trade/all` in your browser, save the file as `instruments.csv`, and place it directly into the root directory.

---

## Benchmarking Suite & Performance Telemetry

The Benchmarking Suite (`benchmarking/bench_launcher.py` and `benchmarking/bench_metrics.py`) provides head-to-head performance testing under live market conditions.

### How Telemetry Works

When benchmarking is initiated, child processes run with `BENCHMARK_MODE=1`. This injects two telemetry columns into every generated CSV row:

1. **$T_1$ Arrival (`t1_arrival`):** Unix epoch timestamp in seconds (with microsecond precision) captured at the exact moment a market tick hits the WebSocket callback `on_tick()`.
2. **$T_2$ Write (`t2_write`):** Unix epoch timestamp in seconds captured immediately prior to flushing the batch of rows to disk.

### Metric Definitions & Units

| Metric | Measurement Unit | Description |
| --- | --- | --- |
| **$T_1$ Arrival** | Seconds (Epoch) | Unix timestamp recorded when tick enters WebSocket callback. |
| **$T_2$ Write** | Seconds (Epoch) | Unix timestamp recorded when tick batch is flushed to disk. |
| **Latency ($\Delta t$)** | Milliseconds ($\text{ms}$) | Total end-to-end pipeline processing time: $(T_2 - T_1) \times 1000$. |
| **Average TPS** | Ticks / Second | Total processed ticks divided by total active session duration. |
| **Peak TPS** | Ticks / Second | Maximum number of ticks written to disk within any single 1-second window. |
| **P50 Latency** | Milliseconds ($\text{ms}$) | Median processing delay (50% of ticks were processed faster than this value). |
| **P99 Latency** | Milliseconds ($\text{ms}$) | 99th percentile processing delay (represents worst-case latency under peak stress). |
| **Price Units** | Indian Rupees ($\text{₹}$) | Standardized currency unit across all outputs (LTP, OHLC, strikes, spot prices). |

### Staggered Duration Parity in Head-to-Head Mode

When running Head-to-Head benchmarks (`mode 3`), the launcher applies a 20-second delay (`STAGGER_SECONDS = 20`) between spawning the Base System and the Redis System to prevent WebSocket login rate-limiting.

To maintain strict duration parity, `bench_launcher.py` manages process lifecycles independently:

* Base System starts at $T = 0\text{s}$ and terminates at $T = \text{duration}$.
* Redis System starts at $T = 20\text{s}$ and terminates at $T = \text{duration} + 20\text{s}$.
* Both systems execute for the **exact target duration** (e.g., 600s vs. 600s), ensuring accurate side-by-side metric comparisons.

---

## Operational Manual & Step-by-Step Tutorial

### Step 1: Environment Activation & Redis Service

Open your terminal, navigate to the project directory, activate the virtual environment, install dependencies, and ensure Redis is running:

```bash
cd /path/to/arrow_pipeline

# Activate virtual environment (Linux/macOS)
source venv/bin/activate

# Activate virtual environment (Windows)
venv\Scripts\activate


# Start Redis Server (WSL2 / Linux)
sudo service redis-server start

```

### Step 2: Diagnostic Socket Health Check (Optional)

Run the built-in Redis latency probe to verify local socket latency before streaming:

```bash
python redis_system/redis_ping.py

```

### Step 3: Running Production Data Collection

#### Option A: Running the Base System (`base_system/launcher.py`)

Launch the master control panel:

```bash
python base_system/launcher.py

```

##### Menu Exploration & Options:

* **Option 1: Track New Stocks / Options** — Opens the interactive batch builder to select instruments and launch a worker process.
* **Option 2: View Running Tracking Windows** — Displays active system Process IDs (PIDs) and tracked assets. Allows selective termination of running workers.
* **Option 3: Close All Tracking Windows** — Sends shutdown signals to all active background workers.
* **Option 4: Exit** — Safely exits the control panel with an prompt to clean up running windows or leave them running detached.

##### Detailed Walkthrough for Option 1 (Batch Building & Session Launch):

1. **Search Stock Entry**: Type an equity name or symbol (e.g., `RELIANCE` or `HDFCBANK`). As you type, dynamic auto-complete matches will appear.
2. **Advanced Route Fork**: If you press Enter on a blank search bar, you enter the configuration fork:
* Select `1` to search for an equity asset.
* Select `2` to search for derivative contracts directly by typing an underlying symbol.
* Press Enter again on a blank field to return safely to the main menu dashboard without error.


3. **Adding Assets & Derivative Contract Selection**:
* Once a stock is selected, it is locked into your active session cache.
* Select `1. Add derivative/option linked to current stock` to open contract selection: choose contract type (`1. Futures`, `2. Call Option (CE)`, `3. Put Option (PE)`), search available strikes/expiries, and pick the contract number to add it to the batch.
* Select `2. Add a different equity stock` to add another stock to the current queue.


4. **Editing and Clearing Batches**:
* Select `4. Edit/Drop assets from this batch` to inspect your active scratchpad stack. Type a specific row number to delete an individual item, or type `ALL` to clear the entire batch.


5. **Storage Layout Selection**:
* Choose `1. Split Files` to write separate, dedicated CSV files per asset (e.g., `HDFCBANK_equity.csv` and `HDFCBANK_CE_750_FnO_analytics.csv`).
* Choose `2. Combined File` to aggregate all tracked instruments inside a single time-stamped tracker sheet.


6. **Process Spawning & Cooldown Gate**:
* Confirm the batch to spawn a new background collection window running `worker.py`. A mandatory 20-second cooldown gate runs to protect broker connection rate limits (can be bypassed by pressing `Ctrl + C`).



#### Option B: Running the Redis System (`redis_system/redis_launcher.py`)

```bash
python redis_system/redis_launcher.py

```

* Sharing the same interactive menu and batch-building suite as Option A, the Redis launcher automatically spawns two background processes: `redis_producer.py` and `redis_consumer.py`.
* A built-in 3-second headstart delay ensures the producer initializes the stream key before the consumer attempts consumer group registration (`XGROUP`).

### Step 4: Running a Head-to-Head Benchmark

To compare the latency and throughput of both architectures simultaneously under live market conditions:

```bash
python benchmarking/bench_launcher.py

```

1. Build your instrument tracking batch using the search menu.
2. Select **Test Mode 3 (Both — Head-to-Head Comparison)**.
3. Enter test duration in seconds (e.g., `60`, `120`, or `600` for 10 minutes).
4. The launcher executes the 20-second staggered start and runs both architectures for equal active durations.

### Step 5: Post-Run Analysis & Automatic Cleaning

Immediately after a benchmark session finishes, execute the metrics analysis engine:

```bash
python benchmarking/bench_metrics.py

```

`bench_metrics.py` performs the following automated operations:

1. Scans the workspace for benchmark CSV files using regex filtering (`(?P<base>.+?(?:_equity|_analytics))_(?P<system>bench_base|bench_redis)`).
2. Computes P50 latency, P99 latency, Average TPS, Peak TPS, and total tick counts.
3. Displays a formatted side-by-side comparison table in the terminal.
4. Saves a structured summary report in `benchmarking/results/`.
5. **Telemetry Scrubbing:** Removes `t1_arrival` and `t2_write` columns from data files and renames `bench_*` files back to clean production filenames.

### Step 6: Safe Shutdown Procedures

To terminate active workers cleanly from any launcher interface:

1. Select **Option 2 (View Running Sessions)** to inspect or close specific process IDs (PIDs).
2. Select **Option 3 (Close All Sessions)** to send termination signals to all active background engines.
3. Select **Option 4 (Exit)** to safely close the control panel.
4. Alternatively, press **`Ctrl + C`** once in any spawned worker console and allow 2–3 seconds for memory queues to flush to disk before closing the window.
