# Bitcoinoo

## 1. Project Overview

Bitcoinoo combines Binance's live BTC/USDT feed with historical archives at one-second resolution. It gives analysts a common view of price, trading activity, taker buy and sell volume, momentum, and realized volatility across UTC and Cairo time.

## 2. Architecture

### Data flow

```mermaid
flowchart LR
    subgraph Speed["Speed layer"]
        WS["Binance WebSocket"] --> Producer["Python producer"]
        Producer --> Kafka[("Kafka · streaming Bronze")]
        Kafka --> Stream["Spark Structured Streaming"]
    end
    subgraph Batch["Batch layer"]
        Vision["Binance Vision"] --> Airflow["Airflow archive download"]
        Airflow --> Bronze[("Bronze · historical CSV")]
        Bronze --> Spark["PySpark batch"]
    end
    subgraph Lake["Medallion storage"]
        Silver[("Silver · unified Delta candles")]
        Gold[("Gold · Delta star schema")]
    end
    subgraph Analytics["Analytics"]
        DBT["dbt on Trino"]
        SQL["Trino SQL"]
        BI["Power BI · Delta Import"]
    end
    Stream --> Silver
    Spark --> Silver
    Silver --> DBT --> Gold
    Gold --> SQL
    Gold --> BI
```

1. **Stream** closed candles from the Binance WebSocket to Kafka. Spark normalizes the payloads, merges the candles into Silver, and checkpoints Kafka progress.
2. **Backfill** historical candles from Binance Vision. Airflow downloads and verifies the archives, then PySpark writes the normalized data to the same Silver table.
3. **Transform** Silver data with dbt and Trino. Gold holds the dimensional model used for SQL analysis and Power BI.

### ELT Data Flow

```mermaid
flowchart TD
    Airflow["Apache Airflow"]
    Vision["Binance Vision"] --> Download["Download and verify archives"]
    Download --> Bronze[("Bronze · Historical CSVs")]
    Bronze --> Batch["PySpark batch"]
    Kafka[("Kafka · Closed BTC/USDT candles")] --> Streaming["Spark Structured Streaming"]
    Batch --> Silver[("Silver · Unified Delta candles")]
    Streaming --> Silver
    Silver --> Register["Register Silver in Trino"]
    Register --> Stage["dbt · stg_binance_klines_1s"]
    Stage --> Fact["Gold fact · fct_btc_klines_1s"]
    Dims["Gold dimensions · Date, Time, Market Regime"] --> Fact
    Fact --> Tests["dbt data quality tests"]

    Airflow -. Orchestrates .-> Download
    Airflow -. Orchestrates .-> Batch
    Airflow -. Orchestrates .-> Register
    Airflow -. Orchestrates .-> Tests
```

### Technologies

| Technology | Role |
| --- | --- |
| Apache Kafka | Buffers the Binance WebSocket feed. |
| Apache Spark and Delta Lake | Process historical and streaming candles and store the Silver and Gold tables. |
| Apache Airflow | Orchestrates archive downloads, batch loads, and dbt runs. |
| Trino and dbt | Query the lake, build the Gold models, and validate their data. |
| Docker Compose and Power BI | Run the stack locally and explore the Gold data in the report. |

### Project structure

```text
Bitcoinoo/
├── airflow/
│   ├── dags/
│   │   ├── DAG-BTC.py
│   │   ├── daily_btc_batch_and_dbt.py
│   │   ├── streaming_btc_incremental_dbt.py
│   │   └── scripts/
│   │       └── register_trino_silver.py
│   ├── Dockerfile
│   └── requirements.txt
├── dashboard/
│   ├── BTC.pbix
│   └── BTC.pbit
├── data/
│   └── .gitkeep
├── dbt-transformations/
│   ├── dbt_project.yml
│   ├── profiles.yml
│   ├── models/
│   │   ├── staging/
│   │   │   ├── sources.yml
│   │   │   └── stg_binance_klines_1s.sql
│   │   ├── marts/
│   │   │   ├── dim_date.sql
│   │   │   ├── dim_time.sql
│   │   │   ├── dim_market_regime.sql
│   │   │   ├── fct_btc_klines_1s.sql
│   │   │   └── marts_schema.yml
│   │   └── metricflow_time_spine.sql
│   └── tests/
│       ├── assert_high_greater_than_low.sql
│       └── assert_positive_prices.sql
├── docs/
│   ├── architecture_diagrams/
│   │   └── 01_star_schema.drawio.svg
│   ├── bronze_historical_data_dictionary.md
│   ├── bronze_streaming_data_dictionary.md
│   └── gold_data_dictionary.md
├── kafka-streaming/
│   ├── Dockerfile
│   └── producer/
│       ├── main.py
│       ├── requirements.txt
│       └── verify.py
├── spark-jobs/
│   ├── batch_historical_ingest.py
│   └── stream_bronze_to_silver.py
├── tests/
├── trino/
│   └── etc/
│       └── catalog/
│           └── delta.properties
├── docker-compose.yml
├── Makefile
├── LICENSE
└── README.md
```

## 3. Data Modeling

### Star schema

![Gold star schema with UTC and Cairo date and time dimensions](docs/architecture_diagrams/01_star_schema.drawio.svg)

| Model | Purpose |
| --- | --- |
| `fct_btc_klines_1s` | One closed BTC/USDT candle per UTC opening second, with OHLCV, log returns, 14-second RSI, 60-second realized volatility, and taker imbalance. |
| `dim_date` | Calendar attributes for the fact's UTC `date_utc_key` and Cairo `date_eg_key`. |
| `dim_time` | Second-of-day attributes for the fact's UTC `time_utc_key` and Cairo `time_eg_key`. |
| `dim_market_regime` | Market classifications for momentum, volatility, taker imbalance, and candle range. |

The Silver staging model, `stg_binance_klines_1s`, feeds the Gold fact. Silver stores prices and volumes as `DECIMAL(18, 8)` and partitions the underlying Delta table by UTC year and month. [Gold data dictionary](docs/gold_data_dictionary.md)

## 4. Power BI

Open the [Power BI report](dashboard/BTC.pbix) or the [report template](dashboard/BTC.pbit).

The saved report snapshot shows approximately **211,000 trades**, **43.75% buy pressure**, and a **2.46% price decline**. Average RSI was **48.08**. The report lets you compare these measures using date, hour, and volatility-regime filters.

## 5. Running Bitcoinoo

### Local setup

Use Linux or WSL2 with Git, GNU Make, Python 3.11 in an active virtual environment, and Docker with Compose v2. Run from the repository root:

```bash
make init && make build && make up-full
```

`make init` prepares `.env`, local data directories, and development dependencies. `make build` builds the images for the full stack. `make up-full` starts the services.

- **Historical data** — Open Airflow using the credentials in `.env`. Trigger `download_binance_btcusdt_historical` with a small date range that has published archives, such as `{"start_date":"2026-11-01","end_date":"2026-11-01"}`. After the download, check `daily_btc_batch_and_dbt` for the Spark and dbt run. Trigger it manually if a downstream run has not started.
- **Live data** — Start the WebSocket producer alongside the full stack:

  ```bash
  docker compose --profile full-stack up -d --build kafka-producer
  ```

- **Check the stack** — Use `docker compose --profile full-stack ps -a` for service status, `make logs` for logs, and Trino to query `delta.gold.fct_btc_klines_1s` after the Gold run completes.

### Ports

| Service | Published host port |
| --- | --- |
| Airflow UI | `8085` |
| Spark Master UI | `8081` |
| Trino | `8082` |
| Kafka | `9092` |
| Spark Master RPC | `7077` |
| PostgreSQL (Airflow metadata) | `5433` |

### Cloud access over SSH

When the stack runs on a cloud VM, run this from your own machine. Replace `<username>` and `<public_ip>` with the VM login and public IP.

```bash
ssh -i id_rsa -N -L 8080:localhost:8080 -L 8085:localhost:8085 "<username>@<public_ip>"
```

Keep the tunnel open and browse to [Airflow on localhost:8085](http://localhost:8085). Airflow listens on `8080` inside its container, and Compose publishes it on `8085` on the VM. The extra `8080` forward is useful when a service also listens on that port on the VM. To reach Trino through the same tunnel, add `-L 8082:localhost:8082` before the SSH destination.

## 6. Data Quality and Testing

| Check | Coverage |
| --- | --- |
| Historical archives | SHA-256 checksum verification, corrupt archives, and incomplete downloads. |
| Live ingestion | Closed-candle filtering, invalid payload handling, and WebSocket reconnection. |
| Gold schema | Unique keys, required fields, and links from the fact to its date, time, and market regime dimensions. |
| Candle validity | Positive prices and a high price greater than or equal to the low price. |
| Airflow DAGs | Syntax, naming, and the Silver registration step. |

Run the checks from the repository root. The dbt checks require a running stack with Gold populated.

```bash
make test      # Python tests
make lint      # pre-commit formatting and lint checks
make dbt-test  # SQL data-quality checks against Trino
```

## 7. Engineering Skills Demonstrated

- **Streaming ingestion** — Consume Binance WebSocket events through Kafka and use Spark checkpoints to resume processing.
- **Historical ingestion** — Download and verify Binance Vision archives, then normalize historical and live candles to the same Silver schema.
- **Lakehouse design** — Partition Delta Lake tables by time and merge candle records by key so retries can update existing rows.
- **Dimensional modeling** — Build a one-second Gold fact and reusable date and time dimensions for UTC and Cairo analysis.
- **Orchestration and testing** — Coordinate ingestion, table registration, and dbt transformations with Airflow. Validate data with SQL assertions and pipeline behavior with Python tests.
- **Analytics delivery** — Use Power BI to explore trading activity, taker imbalance, price momentum, and realized volatility.

## 8. Authors and Contributors

- [@Gon20000](https://github.com/Gon20000) — WebSocket producer, Kafka setup, and container infrastructure.
- [@sabry1969](https://github.com/sabry1969) — Historical Spark processing, pipeline stabilization, and dbt configuration.
- [@ahmedmaghrabi28](https://github.com/ahmedmaghrabi28) — Data contracts, star schema, and Gold dbt models.
- [@youssef-213](https://github.com/youssef-213) — Airflow orchestration for Binance Vision archives.
- [@ZiaddRedaa](https://github.com/ZiaddRedaa) — Spark Structured Streaming and the Power BI dashboard.

## 9. License

Bitcoinoo is licensed under the Apache License 2.0. See the repository's [LICENSE](LICENSE) file for the full terms.
