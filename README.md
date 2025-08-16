# Disruptor Order-Book Simulator

A high-performance, lock-free order book simulator in Java, using the LMAX Disruptor for event processing, able to replay LOBSTER tick data at 10µs/event, with persistence via Chronicle Queue, and benchmarking via JMH.

---

## Features
- Lock-free matching engine backed by LMAX Disruptor queue
- Replay LOBSTER tick data at 10 µs/event
- Java 17, JMH micro-benchmarks, Chronicle-Queue persistence

---

## Project Structure

```
disruptor-orderbook-simulator/
├── src/
│   ├── main/
│   │   ├── java/
│   │   │   └── com/yourorg/orderbook/
│   │   │       ├── engine/         # Core L2 book & matching engine
│   │   │       │   ├── OrderBook.java
│   │   │       │   └── RiskManager.java
│   │   │       ├── adapters/       # FIX/ITCH in, CSV/Chronicle out  
│   │   │       │   ├── FixAdapter.java
│   │   │       │   ├── ItchAdapter.java
│   │   │       │   └── CsvOutputAdapter.java
│   │   │       ├── bench/          # JMH + jitter plots
│   │   │       │   └── OrderBookBenchmark.java
│   │   │       ├── examples/       # Sample strategies / replayers
│   │   │       │   ├── MarketMakingStrategy.java
│   │   │       │   ├── MomentumStrategy.java
│   │   │       │   └── IntegratedExample.java
│   │   │       ├── disruptor/      # Disruptor event classes
│   │   │       ├── lobster/        # LOBSTER data parsing/replay
│   │   │       ├── persistence/    # Chronicle Queue integration
│   │   │       └── App.java        # Main entry point
│   └── test/
│       └── java/
│           └── com/yourorg/orderbook/
│               └── engine/         # Unit tests
├── lobster-data/                   # LOBSTER sample data
├── pom.xml                         # Maven build file
└── README.md
```

---

## Key Implementation Details

### 1. Matching Engine (`engine/`)
- Implements a lock-free order book using concurrent data structures.
- Handles order types: Limit, Market, Cancel.
- Matching logic is price-time priority.

### 2. Disruptor Integration (`disruptor/`)
- Defines event classes (e.g., `OrderEvent`).
- Sets up Disruptor RingBuffer for event processing.
- Event handlers process and match orders.

### 3. LOBSTER Data Replay (`lobster/`)
- Parses LOBSTER CSV files.
- Replays events at 10µs intervals using precise timing.

### 4. Persistence (`persistence/`)
- Integrates Chronicle Queue for event and snapshot persistence.

### 5. Benchmarks (`benchmarks/`)
- JMH micro-benchmarks for throughput and latency.

---

## Navigating the Source Code

- **`App.java`**: Entry point. Sets up Disruptor, loads config, starts replay.
- **`engine/`**: Core order book and matching logic.
- **`disruptor/`**: Event classes and Disruptor setup.
- **`lobster/`**: LOBSTER data parsing and replay logic.
- **`persistence/`**: Chronicle Queue integration.
- **`benchmarks/`**: JMH benchmarks for performance testing.
- **`lobster-data/`**: Place LOBSTER CSV files here for replay.

---

## Build & Run

1. **Build:**
   ```sh
   mvn clean package
   ```

2. **Run Simulator (LOBSTER replay):**
   ```sh
   java -jar target/disruptor-orderbook-simulator-1.0-SNAPSHOT.jar
   ```

3. **Run Integrated Example (with strategies):**
   ```sh
   java -cp "target/classes;target/dependency/*" com.yourorg.orderbook.examples.IntegratedExample
   ```

4. **Run Benchmarks (with p50/p99 latency analysis):**
   ```sh
   java -cp "target/classes;target/dependency/*" com.yourorg.orderbook.bench.OrderBookBenchmark
   ```

5. **Start FIX/ITCH Adapters:**
   - FIX adapter listens on port 7001
   - ITCH adapter listens on port 7002
   - CSV output written to `trades.csv` and `orders.csv`

---

## Requirements
- Java 17+
- Maven

---

## Resources
- [LMAX Disruptor](https://lmax-exchange.github.io/disruptor/)
- [Chronicle Queue](https://chronicle.software/products/chronicle-queue/)
- [JMH](https://openjdk.org/projects/code-tools/jmh/)
- [LOBSTER Data Format](https://lobsterdata.com/info/DataStructure.php)

## Running with LOBSTER Data

1. Copy or rename your LOBSTER message CSV (e.g., MSFT_2012-06-21_34200000_57600000_message_5.csv) to:
   ```
   lobster-data/sample.csv
   ```
   (Create the `lobster-data` folder at the project root if it does not exist.)
2. Run the app:
   ```sh
   mvn clean package
   java -jar target/disruptor-orderbook-simulator.jar
   ``` 