#  ForexStreamer — Real-Time Forex Data Pipeline

A two-component system that captures live and historical forex market data from cTrader and stores it in a PostgreSQL database for quantitative analysis and machine learning workflows.

---

##  Objective

The goal of this project is to build a reliable, low-latency data pipeline that:

- Extracts historical OHLCV candlestick data and real-time tick data directly from a broker via cTrader
- Transmits that data over a local TCP connection to a Python receiver
- Persists the data in a structured PostgreSQL database
- Provides a clean, timestamped dataset ready for feature engineering and predictive modeling

The system is designed to run continuously during market hours, accumulating both historical context and live price movements for any forex symbol available in cTrader (e.g., EURUSD, GBPUSD).

---

##  Data Preparation

### Source

Data is sourced directly from a broker's feed through the **cTrader trading platform** using the cAlgo API (C#). No third-party data vendors are required.

### Data Types Collected

| Type | Description | Frequency |
|------|-------------|-----------|
| **Candlestick (OHLCV)** | Open, High, Low, Close, Volume per 5-minute bar | Every 5 minutes |
| **Tick** | Bid price, Ask price, Mid price | Every price change (~ms) |

### Historical Depth

- Up to **2,000 candles** of 5-minute data are loaded on startup
- This covers approximately **7 calendar days** (≈ 10,000 minutes of market data)
- Due to forex market closures on weekends, this represents roughly **2 trading weeks**

### Data Transmission Format

Data is sent as plain-text CSV lines over TCP:

```
# Candlestick format:
CANDLE,EURUSD,5m,2024-01-15T10:30:00Z,1.0850,1.0860,1.0845,1.0855,1234

# Tick format:
2024-01-15T10:30:00.123Z,1.08500,1.08502,1.08501
```

---

##  Data Processing Steps

![Forex Data Pipeline](images/forex_pipeline_architecture.png)

### 1. Ingestion (C# — cTrader Robot)

- On startup, the robot loads historical 5-minute bars using `MarketData.GetBars(TimeFrame.Minute5)`
- Each bar is serialized to a comma-separated string using `InvariantCulture` to ensure consistent decimal formatting regardless of the system locale
- Data is streamed over a TCP socket to `127.0.0.1:9999`
- New completed candles are sent automatically via the `BarOpened` event
- Live ticks are sent on every `OnTick()` event


---

![ctrader calgo](images/ctrader_calgo.png)


---

### 2. Reception and Parsing (Python — Receiver)

- The Python server listens on port `9999` and accepts one connection at a time
- Incoming bytes are accumulated in a string buffer and split line by line on `\n`
- Each line is parsed by `parsear_mensaje()`, which identifies whether it is a `CANDLE` or `TICK` based on the prefix
- Timestamps are converted from ISO 8601 UTC strings to timezone-aware Python `datetime` objects

---

![conecting python](images/conecting_receiver.png)


---
### 3. Persistence (PostgreSQL)

- Parsed candles are inserted into the `candles` table with an `ON CONFLICT DO NOTHING` clause to handle duplicates gracefully
- Ticks are inserted into the `ticks` table sequentially
- Each insert is committed immediately to minimize data loss in case of disconnection


---

![conecting python](images/data_streamer_play.png)

![conecting python](images/ticks_real_time.png)

---

##  Database Schema

```sql
-- Candlestick table
CREATE TABLE candles (
    id        SERIAL PRIMARY KEY,
    symbol    VARCHAR(10),
    timeframe VARCHAR(5),
    timestamp TIMESTAMPTZ,
    open      NUMERIC,
    high      NUMERIC,
    low       NUMERIC,
    close     NUMERIC,
    volume    BIGINT,
    UNIQUE (symbol, timeframe, timestamp)
);

-- Tick table
CREATE TABLE ticks (
    id        SERIAL PRIMARY KEY,
    tick_time TIMESTAMPTZ,
    bid       NUMERIC,
    ask       NUMERIC,
    mid       NUMERIC
);
```

---


### 4. Deduplication

- The `candles` table has a unique constraint on `(symbol, timeframe, timestamp)`
- Any candle already present in the database is silently ignored and counted as a duplicate
- This allows the system to restart safely without creating duplicate records

---

##  Feature Engineering

The raw OHLCV and tick data stored in PostgreSQL serves as the foundation for deriving the following features:

### Candlestick-Based Features

| Feature | Formula | Description |
|---------|---------|-------------|
| **Candle Body** | `Close - Open` | Direction and magnitude of price movement |
| **Upper Shadow** | `High - max(Open, Close)` | Buying/selling pressure at highs |
| **Lower Shadow** | `min(Open, Close) - Low` | Buying/selling pressure at lows |
| **Range** | `High - Low` | Volatility within the bar |

### Spread and Liquidity (from Ticks)

| Feature | Formula | Description |
|---------|---------|-------------|
| **Bid-Ask Spread** | `Ask - Bid` | Transaction cost / liquidity proxy |
| **Mid Price** | `(Bid + Ask) / 2` | Fair value estimate |
| **Spread Volatility** | `std(spread) over window` | Market stress indicator |

---

##  Methodology

### Data Collection Pipeline

```
cTrader (C# Robot)
    │
    ├── On startup: load N historical 5m candles
    ├── On bar close: send completed OHLCV candle
    └── On every tick: send Bid / Ask / Mid
          │
          ▼ TCP (localhost:9999)
          │
    Python Receiver
          │
          ├── Parse incoming lines
          ├── Deduplicate candles
          └── Persist to PostgreSQL
```

---

##  What Happens if the Socket Drops?

This is one of the most important reliability questions for a live data pipeline. Here is the current behavior of the system and what is not yet implemented.

![conection close](images/connection_close.png)

### Current Behavior

**On the C# side (cTrader robot):**
- If the TCP write fails (e.g., Python crashed), the `OnTick()` and `EnviarVela()` methods catch the exception and print a warning (` Error tick` / ` Error vela`) to the cTrader log
- The robot does **not** stop automatically — it keeps running and attempting to write on every tick
- Since there is no reconnection logic, every subsequent write will also fail silently until the robot is manually restarted

**On the Python side (receiver):**
- The `select.select()` loop checks for incoming data every 5 seconds
- If no data arrives for **30 seconds** (`TIMEOUT_SEGUNDOS`), it logs a warning and sends an empty byte to probe the socket
- If the probe fails (socket already closed), it breaks the loop and exits
- The `finally` block always runs, printing a summary and closing DB connections cleanly

###  What is NOT Implemented (Known Limitations)

| Feature | Status |
|---------|--------|
| **Automatic reconnection (C#)** |  Not implemented — robot must be restarted manually |
| **Automatic reconnection (Python)** |  Not implemented — script exits on disconnect |
| **Retry logic** | ✗ No retry queue for failed inserts or failed sends |
| **Structured logs** |  Logging is console `print()` only, no log files or log levels |

###  What is Protected

- **Data already in PostgreSQL is safe** — a socket drop does not affect the database
- **Candle deduplication on reconnect** — when the robot restarts and resends historical candles, duplicates are automatically ignored via `ON CONFLICT DO NOTHING`
- **No corrupt inserts** — each insert is committed individually, so a crash mid-session does not leave partial rows


For the C# robot, a reconnection pattern would involve wrapping the send logic in a method that attempts to re-establish `TcpClient` if the stream is no longer writable, before retrying the send.

---

##  Results

>  This section will be populated as data accumulates and analysis is conducted.

Preliminary observations from the ingestion system:

- The pipeline successfully ingests **2,000 historical candles** per startup in under **10 seconds**
- Duplicate detection works correctly across restarts — previously stored candles are skipped without errors
- Tick ingestion runs continuously with no observed data loss during normal market hours
- The `ON CONFLICT DO NOTHING` strategy ensures the database remains clean without manual intervention

---

##  Key Findings

>  This section will be updated as data accumulates.

Initial structural observations:

- **Data quality is high** — no missing timestamps observed during continuous market hours
- **Spread behavior** varies significantly between sessions, with the widest spreads observed at market open and close
- **Weekend gaps** between Friday close and Sunday open are visible in the timestamp sequence and must be handled in any time-series model
- **Tick density** is much higher during the London-New York overlap (13:00–17:00 UTC), which may be useful as a feature itself

---

##  Conclusion

This project provides a solid foundation for forex data collection. By combining the native broker integration of cTrader with a lightweight Python TCP server and PostgreSQL storage, the system achieves:

- **Real-time data capture** at tick resolution
- **Historical context** of up to 2 weeks of 5-minute candles
- **Robust deduplication** allowing safe restarts
- **Clean separation of concerns** between data collection (C#) and data processing (Python)

The dataset produced is directly usable for building and backtesting quantitative trading strategies or training machine learning models for price prediction.

Future work includes adding automatic reconnection logic on both sides, structured logging to files, and a retry queue for data sent during disconnections.


##  How to Run

### Prerequisites
- cTrader platform with a live or demo broker account
- Python 3.9+
- PostgreSQL 13+
- Python dependencies: `psycopg2`

### Steps

1. Create the database and tables using the schema above
2. Start the Python receiver:
```bash
   python data_tick_receiver.py
```
3. In cTrader, attach the `ForexStreamer` robot to any chart (e.g., EURUSD 5m)
4. Configure parameters if needed (host, port, number of historical candles)
5. Start the robot — data will begin flowing immediately

---
