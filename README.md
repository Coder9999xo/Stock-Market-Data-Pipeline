
# Arrow Trade Real-Time Data Pipeline & Analytics (v2.1)

A high-throughput, multi-threaded market data ingestion, queuing, and quant analytics engine built to capture, process, and analyze live streaming data from the Arrow Trade WebSocket API.

The engine supports **two interchangeable architectures**: the original **Base System**, a native in-process queue built on Python's `queue.Queue` for single-machine simplicity, and the **Redis System**, a zero-dropped-tick, distributed **Redis Streams** architecture (`XADD` / `XREADGROUP`) for decoupled, horizontally scalable ingestion. Both compute local Black-Scholes Greeks (IV, Delta, Gamma, Theta, Vega) in real time.

Version 2.0 introduced the Redis Stream Architecture on top of the existing Base System, a dedicated **Head-to-Head Benchmarking Suite** with microsecond-level telemetry, standardized Rupee price representation across all outputs, and automated post-run data cleaning.

### What's New in v2.1

* **Scaling Benchmark Runner integration** — `bench_scaling.py` is now a first-class part of the pipeline architecture, sitting alongside `bench_launcher.py` as its own automated consumer-scaling entry point (see the [Architecture Layout](#architecture-layout) diagram below).
* **10ms Adaptive Flush** — the Redis consumer's `BatchedCsvWriter` now flushes on 5 ticks *or* a 10ms timeout, whichever comes first. This eliminated buffer starvation on illiquid options under high multi-consumer load and drove a large drop in P50/P99 write latency. See [The 10ms Adaptive Flush](#the-10ms-adaptive-flush) for details.
* **Dynamic horizontal scaling** — the hardcoded 5-consumer cap in `redis_system/redis_launcher.py` has been removed. Consumer count must now be entered explicitly at launch, with no upper limit and no default, so sessions can scale out to as many consumers as the deployment needs.

---

## Table of Contents

1. [Architecture Layout](#architecture-layout)
2. [Architecture Overview: Base vs. Redis System](#architecture-overview-base-vs-redis-system)
3. [The 10ms Adaptive Flush](#the-10ms-adaptive-flush)
4. [Benchmarking Suite & Performance Telemetry](#benchmarking-suite--performance-telemetry)
5. [CLI Command Usage](#cli-command-usage)
6. [Prerequisites & Environment Setup](#prerequisites--environment-setup)
7. [Daily Instrument Token Management](#daily-instrument-token-management)
8. [Operational Manual & Step-by-Step Tutorial](#operational-manual--step-by-step-tutorial)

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
[ Base System Launcher ]               [ Redis System Launcher ]                   [ Benchmark Launcher ]                  [ Scaling Benchmark Runner ]
  (base_system/launcher.py)              (redis_system/redis_launcher.py)            (benchmarking/bench_launcher.py)         (benchmarking/bench_scaling.py)
      │                                            │                                          │                                          │
      ▼ Spawns                                     ▼ Spawns                                   ▼ Spawns                                   ▼ Spawns (1..N consumers, looped)
┌──────────────────────────────┐             ┌──────────────────────────────┐           ┌──────────────────────────────┐           ┌──────────────────────────────┐
│ worker.py                    │             │ redis_producer.py            │           │ Head-to-Head Execution       │           │ redis_producer.py            │
│  ├── Thread 1: Stream Engine │             │  └── WebSocket Ingestion     │           │  ├── Spawns Base System      │           │ + N × redis_consumer.py      │
│  ├── Shared Memory Queue     │             │  └── XADD Pipeline Batching  │           │  ├── 20s Staggered Delay     │           │ (per scaling step)           │
│  ├── Thread 2: Raw CSV Write │             └──────────────┬───────────────┘           │  └── Spawns Redis System     │           └──────────────┬───────────────┘
│  └── Thread 3: Quant Engine  │                            │ Redis Stream              └──────────────┬───────────────┘                          │ Writes
│       (BS IV & Option Greeks)│                            ▼                                         │ Writes                                   ▼
└──────────────────────────────┘             ┌──────────────────────────────┐                         ▼                            [ Telemetry Raw CSVs ]
                                             │ redis_consumer.py            │              [ Telemetry Raw CSVs ]                                │
                                             │  ├── XREADGROUP Consumer     │                         │                                          │ calls directly
                                             │  ├── In-Memory Spot Cache    │                         ▼                                          ▼
                                             │  └── Quant Analytics Engine  │              [ bench_metrics.py ]  <───────── aggregate_system_metrics() ─────┘
                                             │       (BS IV & Option Greeks)│               ├── Side-by-Side Comparison
                                             └──────────────────────────────┘               ├── Latency & TPS Analysis
                                                                                            └── Telemetry Scrubbing

```

`bench_launcher.py` invokes the full `bench_metrics.py` script as a separate post-run step, while `bench_scaling.py` imports and calls `bench_metrics.aggregate_system_metrics()` directly in-process after every scaling step — both paths converge on the same aggregation logic.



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
* **Producer (`redis_producer.py`):** Captures WebSocket market ticks and publishes them into a Redis Stream via pipeline batching (`BATCH_SIZE = 10` or `FLUSH_INTERVAL_SECONDS = 0.01`, i.e. 10ms).
* **Consumer (`redis_consumer.py`):** Consumes stream entries via consumer groups (`XREADGROUP`), updates the local spot cache, executes the Black-Scholes engine for options analytics, writes output CSVs, and acknowledges entries via `XACK`.

#### Consumer Storage Layouts

Each `redis_consumer.py` worker writes to disk using one of two layouts, selected per session:

| Layout | Mechanism | Best For |
|---|---|---|
| **COMBINED** | A single shared write buffer for all instruments on that consumer. High-velocity equity ticks push slower option ticks to disk immediately, since every write to the shared buffer resets the flush clock. | Low consumer counts, mixed equity + option batches where option ticks must not stall behind idle buffers. |
| **SPLIT** | Isolated, per-instrument write buffers and file handles — no instrument shares a lock with another. | High consumer scale (10+ workers), where a single shared buffer would create file-lock contention across concurrent writers. |

**COMBINED** trades isolation for latency: it guarantees that a stream containing both fast (equity) and slow (option) ticks never lets the slow ticks sit unflushed, because *any* tick on the buffer counts toward the flush trigger. **SPLIT** trades that shared benefit for horizontal scalability: at high consumer counts, giving every instrument its own buffer removes the lock contention that would otherwise cap throughput.

Layout is selected explicitly at launch (`--layout SPLIT|COMBINED`) — there is no default; pick the layout that matches your consumer count and instrument mix.

---

## The 10ms Adaptive Flush

The single largest performance change in v2.0 is the **`BatchedCsvWriter`** — a dual-trigger batching writer that replaced the old fixed-count flush.

**The problem:** the original writer flushed strictly every *N* ticks. On illiquid options with sparse tick flow, a partially-filled buffer could sit unflushed indefinitely — the write simply never happened until enough ticks arrived, starving downstream consumers of fresh data and inflating tail latency.

**The fix:** `BatchedCsvWriter` flushes on **whichever condition is met first**:

- **5 ticks** accumulated in the buffer, **or**
- **10ms** elapsed since the last flush (a background timer, independent of tick arrival)

```text
tick arrives ──► append to buffer ──┬─► buffer size ≥ 5?  ──► FLUSH
                                     └─► 10ms since last flush? ──► FLUSH
```

This guarantees that no tick — no matter how illiquid the instrument — waits more than ~10ms to hit disk, while still batching aggressively under high-velocity load to avoid per-tick I/O overhead.

**Result:** this eliminated buffer starvation entirely and drove a large drop in both **P50** and **P99** write latency, most visibly on low-frequency option contracts that previously depended on an unrelated instrument's tick volume to trigger a flush.

---

## Benchmarking Suite & Performance Telemetry

The Benchmarking Suite (`benchmarking/bench_launcher.py`, `benchmarking/bench_metrics.py`, and `benchmarking/bench_scaling.py`) provides head-to-head performance testing under live market conditions.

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

### Consumer Scaling Benchmarks (`bench_scaling.py`)

`bench_scaling.py` is the automated **consumer-scaling** runner: it exercises the Redis system end-to-end across an increasing number of consumers and measures how latency and throughput respond, using the same $T_1$/$T_2$ telemetry columns described above.

For consumer counts `1 … --max-consumers`, `bench_scaling.py`:

1. Spawns a fresh `redis_producer.py` against a unique stream key for that run.
2. Spawns exactly `n` `redis_consumer.py` workers against that stream.
3. Runs for `--duration` seconds, then terminates all processes.
4. Aggregates P50/P99 latency and TPS via `bench_metrics.py`.
5. Cools down (10s) and repeats for `n + 1`, unless `--single-run` is set.

At the end it prints a comparison table, writes `benchmarking/results/consumer_scaling_curve_<timestamp>.csv`, and plots a P99-latency-vs-throughput chart.


---

## CLI Command Usage

`bench_scaling.py` is designed to run **entirely from the command line, with no interactive UI**, so it can be scripted, scheduled, or run unattended. Pass `--tokens` to skip the instrument search menu entirely.

**Full scaling sweep (1 → N consumers), COMBINED layout:**

```bash
python benchmarking/bench_scaling.py --tokens 12345,67890 --max-consumers 10 --layout COMBINED --duration 60
```

**Single fixed-consumer-count run** (skips the 1→N loop, tests only `--max-consumers`):

```bash
python benchmarking/bench_scaling.py --tokens 12345,67890 --max-consumers 8 --single-run --layout SPLIT --duration 120
```

**High-scale SPLIT benchmark (recommended above ~10 consumers) with CSVs retained for inspection:**

```bash
python benchmarking/bench_scaling.py --tokens 12345,67890,54321 --max-consumers 20 --layout SPLIT --duration 300 --keep-files
```

### Flag reference

| Flag | Description |
|---|---|
| `--tokens` | Comma-separated instrument tokens. Bypasses the interactive search UI entirely — required for unattended/scripted runs. |
| `--max-consumers` | Highest consumer count to test. With `--single-run`, this is the *only* count tested; without it, the sweep runs `1..max-consumers`. |
| `--single-run` | Skip the 1→N scaling loop and run only `--max-consumers` workers once. |
| `--layout` | `SPLIT` or `COMBINED` — see [Consumer Storage Layouts](#consumer-storage-layouts). |
| `--duration` | Seconds per run (default `60`). |
| `--keep-files` | Retain the raw benchmark CSVs after analysis instead of deleting them. |

> **Note:** the production launcher (`redis_system/redis_launcher.py`) requires you to type an explicit consumer count when starting a session — there is no default. This is intentional: consumer count directly determines which storage layout you should choose, so it must be a deliberate decision rather than a fallback value.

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
* **Storage Layout Selection** works the same way as the Base System (`SPLIT` or `COMBINED`) — see [Consumer Storage Layouts](#consumer-storage-layouts) for how to choose between them based on consumer count.
* **Number of Consumers**: unlike the Base System (which always runs a single worker process), the Redis launcher prompts for how many `redis_consumer.py` workers to spawn against the stream. This value must be entered explicitly — there is no default — since it determines which storage layout is appropriate for the session.

### Step 4: Running a Head-to-Head Benchmark

To compare the latency and throughput of both architectures simultaneously under live market conditions:

```bash
python benchmarking/bench_launcher.py

```

1. Build your instrument tracking batch using the search menu.
2. Select **Test Mode 3 (Both — Head-to-Head Comparison)**.
3. When prompted, enter the number of Redis consumers to spawn — this must be typed explicitly; there is no default, matching the same requirement in `redis_system/redis_launcher.py`.
4. Enter test duration in seconds (e.g., `60`, `120`, or `600` for 10 minutes).
5. The launcher executes the 20-second staggered start and runs both architectures for equal active durations.

To instead run an automated consumer-scaling sweep against the Redis system only (no Base System involved), use `bench_scaling.py` directly — see [CLI Command Usage](#cli-command-usage) above.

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
