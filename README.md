# Arrow Trade Real-Time Data Pipeline (v0.0)

A high-throughput, zero-dropped-tick data ingestion pipeline that connects to the Arrow Trade WebSocket, handles regulatory security protocols, and records real-time market data into structured local CSV files.

## System Architecture

The system uses decoupled execution layers to separate network I/O from storage latency, ensuring no performance bottlenecks on the hot data path:

```text
[ Arrow Trade WebSocket Gateway ] 
       │
       ▼
[ Thread 1: WebSocket Ingest ] 
       │
       ▼
[ Non-Blocking Queue ] 
       │
       ▼
[ Thread 2: CSV Writer Daemon ] 
       │
       ▼
[ Split Token-Based CSVs ]
```

## Prerequisites & Environment

The pipeline relies on Python 3.13 and requires an existing, active virtual environment where the broker SDK (`pyarrow-client`) has already been installed. 

The following environment variables must be set in your terminal before execution to ensure secure credential handling:

* `ARROW_APP_ID`
* `ARROW_APP_SECRET`
* `ARROW_USER_ID`
* `ARROW_PASSWORD`
* `ARROW_TOTP_SECRET`

## Operational Execution Blueprint

Follow these steps to run the Version 0.0 ingestion script:

### Step 1: Navigate to Project Directory
Open your terminal shell and move into your project root folder:
```bash
cd /path/to/your/arrow_pipeline
```

### Step 2: Activate the Virtual Sandbox
Activate your existing virtual environment:
```bash
# On Windows:
venv\Scripts\activate

# On Mac/Linux:
source venv/bin/activate
```

### Step 3: Inject Production Credentials
Load your production API credentials directly into your environmental terminal layer:
```bash
# Windows
set ARROW_APP_ID=your_v2_app_id
set ARROW_APP_SECRET=your_v2_app_secret
set ARROW_USER_ID=your_user_id
set ARROW_PASSWORD=your_password
set ARROW_TOTP_SECRET=your_totp_secret

# Mac/Linux
export ARROW_APP_ID="your_v2_app_id"
export ARROW_APP_SECRET="your_v2_app_secret"
export ARROW_USER_ID="your_user_id"
export ARROW_PASSWORD="your_password"
export ARROW_TOTP_SECRET="your_totp_secret"
```

### Step 4: Run the Pipeline
Start the execution engine:
```bash
python arrow_tick_pipeline.py
```

### Step 5: Graceful Shutdown
When the trading session concludes, click your cursor inside the execution terminal and press `Ctrl + C` exactly once. Allow 2–3 seconds for the queues to drain safely to disk before closing the window.
