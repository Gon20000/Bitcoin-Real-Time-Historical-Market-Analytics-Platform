<div align="center">
  <h1><img src="https://cdn.jsdelivr.net/npm/cryptocurrency-icons@0.18.1/svg/color/btc.svg" width="32" height="32" alt=""> Bitcoinoo</h1>
  <p><strong>One-second BTC/USDT analytics across live and historical markets</strong></p>
  <p>
    <img alt="Binance Spot" src="https://img.shields.io/badge/Binance%20Spot-F0B90B.svg?style=flat-square&amp;logo=binance&amp;logoColor=231F20">
    <img alt="Python" src="https://img.shields.io/badge/Python-3776AB.svg?style=flat-square&amp;logo=python&amp;logoColor=white">
    <img alt="Apache Kafka" src="https://img.shields.io/badge/Apache%20Kafka-231F20.svg?style=flat-square&amp;logo=apachekafka&amp;logoColor=white">
    <a href="#architecture"><img alt="Apache Spark" src="https://img.shields.io/badge/Apache%20Spark-E25A1C.svg?style=flat-square&amp;logo=apachespark&amp;logoColor=white"></a>
    <img alt="Delta Lake" src="https://img.shields.io/badge/Delta%20Lake-00ADD4.svg?style=flat-square&amp;logo=data:image/svg%2Bxml;base64,PHN2ZyB4bWxucz0iaHR0cDovL3d3dy53My5vcmcvMjAwMC9zdmciIHZpZXdCb3g9IjAgMCAzNSAzNSI%2BPHBhdGggZmlsbD0iIzIzMUYyMCIgZD0iTTM0LjU1OTI3MTcsMjguMDkyODQ0NCBMMTguNTM3OTA0NSwwLjY5OTc4MzU4IEMxOC4xNzk2MDg0LDAuMDg3MzEzNjM3OSAxNy4yOTQ0NDg2LDAuMDg3MzEzNjM3OSAxNi45MzYxNTI1LDAuNjk5NzgzNTggTDMuMzIwNjU5NTcsMjMuOTc4OTMxNiBDMy4wODEzOTQ3MSwyNC4zODg0NDczIDMuNTEzMjczNzksMjQuODYxMjA1OCAzLjk0MjUwNzczLDI0LjY1OTkzNDcgQzQuMTE4NzcwMTgsMjQuNTc2OTczNSA0LjMyMjIwNTQzLDI0LjQ5MzUzMTQgNC41NDU1OTk0NSwyNC40MTAzMjk4IEw0LjU0MTAzMDU3LDI0LjQxOTQ2NzUgQzQuNTQxMDMwNTcsMjQuNDE5NDY3NSA0LjkxMzAzMzMyLDI0LjI3NTE4NzIgNS41NDE2MTQ1NywyNC4wNzYwODA0IEM2LjIzNDQwMDU1LDIzLjg2MzI2NjkgNi45OTM1NTU0OCwyMy42NjE3NTU0IDcuNjgwODEwNzIsMjMuNDkxNTA0NiBDOS42MDM4MjY4NiwyMy4wNDc2MDIyIDEyLjEyMzY4MjYsMjIuNjg2MTggMTQuMzk1ODU3MSwyMy4wNjM0NzMgQzE2LjQ4Njk1OTgsMjMuNDEwNDY3MiAxNy45NDMyMjkxLDIzLjk3MDk5NjIgMTkuMDAzOTI5OSwyNC41MjE5MDY2IEMxOS40OTAxNTQ2LDI0Ljc3NDg3OCAxOS45NDk0NDY5LDI0LjE0MDA0NDcgMTkuNTU2MjgzMSwyMy43NTc5NDIzIEMxOC4wMzU1Njg1LDIyLjI4MDAzMDkgMTUuNjk1NTgyMywyMC40OTYwMDQ4IDEyLjEzNjQyNzMsMTkuNzQ4MzkyMyBDMTEuOTgwNjA0NiwxOS43MTU2ODg4IDExLjkwMjQ1MjgsMTkuNTM5OTA3MiAxMS45ODMwMDkzLDE5LjQwMjM2IEwxNy4zNDMyNjM1LDEwLjIzNzQzMzkgQzE3LjUxOTUyNTksOS45MzYzNjg5NSAxNy45NTQ1MzExLDkuOTM2MzY4OTUgMTguMTMwNzkzNSwxMC4yMzc0MzM5IEwyOC4zNjc5NjI5LDI3Ljc0MDgwMDQgQzI4LjU4MzY2MiwyOC4xMDk0MzY2IDI4LjQwMjgzMDYsMjguNTgwMjcxNCAyNy45OTc4ODM5LDI4LjcxNTg5NDkgQzI3LjE5NTY4NTMsMjguOTg0MDE1OCAyNi4yMzc0MjM2LDI5LjE4NDU2NTQgMjUuMTY0Njk5NCwyOS4xODQ1NjU0IEMyNC40ODIyNTM1LDI5LjE4NDU2NTQgMjMuNzk1NzE5NywyOS4xMDQwMDg5IDIzLjEwNzUwMjYsMjguOTQ0MDk4MiBDMjMuMTA3MDIxNiwyOC45NDQwOTgyIDIxLjEyMzY0ODIsMjguNjMxMDEgMTguNDcyMDE2NSwyNy4wNDg5NzYzIEMxNS44MjAzODQ3LDI1LjQ2NzE4MzEgMTAuNzA3ODExNywyMy40NDkxODI0IDQuOTcwOTg1OTIsMjYuNzE2MTY5NyBDMi41MjY2MzY4OSwyOC4yODY5MDE0IDAuODk3OTUyNTk0LDMwLjQzNTIzNTMgMC4wMzk3MjUxODA0LDMxLjc4NDAxNTggQy0wLjA5NDY5NTk4MDgsMzEuOTk1MTQ2IDAuMTM3MzU0ODYxLDMyLjI0NjkxNTEgMC4zNTgxMDM3NDQsMzIuMTI5MDg2MiBDMi4zMjkyMTMzMywzMS4wNzYwODA0IDcuNjQzNzc4NzcsMjguNTg5MTY4NyAxMi40MzI2ODI5LDI5LjQ4MzIyNTcgQzE1LjI3OTA5MzEsMzAuMDE0NDE3NyAxOC41MzE4OTI4LDMyLjE2MzIzMjYgMjEuOTEzMzQyNSwzMy4zOTUzODY1IEMyNy41MDcwOTAzLDM1LjQ2ODIxMzcgMzIuOTkxMTg1MiwzMS45OTUzODY1IDMzLjAwMjk2ODEsMzEuOTg3OTMyIEMzMy41ODI3MzQ1LDMxLjYwNDg2NzcgMzMuOTIzMjM2LDMxLjMxMzY2MiAzMy45ODExODg2LDMxLjI2MzE2MzkgTDM0LjA1MTE2NDUsMzEuMjAyMDg1MiBDMzQuOTQ0OTgxMSwzMC40MjIwMDk2IDM1LjE1ODI3NTUsMjkuMTE2NzUzNyAzNC41NTkyNzE3LDI4LjA5Mjg0NDQiLz48L3N2Zz4%3D">
  </p>
  <p>
    <img alt="Apache Airflow" src="https://img.shields.io/badge/Apache%20Airflow-017CEE.svg?style=flat-square&amp;logo=apacheairflow&amp;logoColor=white">
    <img alt="Astronomer Cosmos" src="https://img.shields.io/badge/Astronomer%20Cosmos-2428B2.svg?style=flat-square">
    <a href="#architecture"><img alt="dbt Core" src="https://img.shields.io/badge/dbt%20Core-FF694B.svg?style=flat-square&amp;logo=data:image/svg%2Bxml;base64,PHN2ZyB4bWxucz0iaHR0cDovL3d3dy53My5vcmcvMjAwMC9zdmciIHZpZXdCb3g9IjAgMCAyNCAyNCI%2BPHBhdGggZmlsbD0iIzIzMUYyMCIgZD0iTTE3LjkwMDQgOS4zNzYzYTguMTQ4OCA4LjE0ODggMCAwIDAtMy4wNDIxLTMuMTIwNmwxLjc3MDguODM4NWExMC4yODc0IDEwLjI4NzQgMCAwIDEgMy43NCAzLjAwMDdsMy4yMzQtNS45Mjk1YTIuODU0NiAyLjg1NDYgMCAwIDAtLjA2MTEtMi45NjA0QzIyLjc1NjYuMDM3MSAyMS4yMTEyLS4zNDA5IDE5Ljk3NTQuMzMyN2wtNS44NzQ5IDMuMjEwMWE0LjM2MTIgNC4zNjEyIDAgMCAxLTQuMTc2MSAwTDQuMTc2OS40MDhhMi44NTQ1IDIuODU0NSAwIDAgMC0yLjk1OTIuMDYzMmMtMS4xNjczLjc4NTMtMS41NDUyIDIuMzMtLjg3MjMgMy41NjU1TDMuNTUgOS45MTA2YTQuMzYxMiA0LjM2MTIgMCAwIDEgMCA0LjE3NzJsLTMuMTI3MiA1Ljc0M2EyLjg2IDIuODYgMCAwIDAgLjA4NSAyLjk5NzRjLjc5NCAxLjE0MzggMi4zMjI1IDEuNTA1NCAzLjU0NDguODM4NWw2LjA1ODEtMy4zMDQ5YTEwLjI4NzcgMTAuMjg3NyAwIDAgMS0zLjAwNTEtMy43NDU0bC0uODM3NC0xLjc3MDhhOC4xNDggOC4xNDggMCAwIDAgMy4xMjA2IDMuMDQyMWwxMC41ODMyIDUuNzc5YzEuMjIxMy42NjYgMi43NDgxLjMwNTUgMy41NDI2LS44MzYzYTIuODY5OSAyLjg2OTkgMCAwIDAgLjA3OTYtMy4wMDE4TDE3LjkwMDQgOS4zNzYzem0zLjM4MDEtNy43MzUxYy42MDIyIDAgMS4wOTA0LjQ4ODIgMS4wOTA0IDEuMDkwNHMtLjQ4ODIgMS4wOTA0LTEuMDkwNCAxLjA5MDQtMS4wOTA0LS40ODgyLTEuMDkwNC0xLjA5MDQuNDg4Mi0xLjA5MDQgMS4wOTA0LTEuMDkwNHpNMi43NDQyIDMuODIyYy0uNjAyMiAwLTEuMDkwNC0uNDg4Mi0xLjA5MDQtMS4wOTA0cy40ODgyLTEuMDkwNCAxLjA5MDQtMS4wOTA0IDEuMDkwNC40ODgyIDEuMDkwNCAxLjA5MDRTMy4zNDY0IDMuODIyIDIuNzQ0MiAzLjgyMnptMCAxOC41MzYzYy0uNjAyMiAwLTEuMDkwNC0uNDg4Mi0xLjA5MDQtMS4wOTA0IDAtLjYwMjIuNDg4Mi0xLjA5MDQgMS4wOTA0LTEuMDkwNHMxLjA5MDQuNDg4MiAxLjA5MDQgMS4wOTA0YzAgLjYwMjItLjQ4ODIgMS4wOTA0LTEuMDkwNCAxLjA5MDR6bTEwLjM1ODUtMTEuNDQ4OWMtMS4yMDA4LS4wMDM1LTIuMTc3Ljk2NzItMi4xODA1IDIuMTY3OWEyLjE3MzggMi4xNzM4IDAgMCAwIC43MDUyIDEuNjA5MWMtMS40ODcyLS4yMDkxLTIuNTIzNC0xLjU4NDMtMi4zMTQyLTMuMDcxNi4yMDkxLTEuNDg3MiAxLjU4NDMtMi41MjM0IDMuMDcxNi0yLjMxNDJhMi43MTk0IDIuNzE5NCAwIDAgMSAyLjMxNDIgMi4zMTQyIDIuMTYyMyAyLjE2MjMgMCAwIDAtMS41OTYzLS43MDU0em04LjE3NzggMTEuNDQ4OWMtLjYwMjIgMC0xLjA5MDQtLjQ4ODItMS4wOTA0LTEuMDkwNCAwLS42MDIyLjQ4ODItMS4wOTA0IDEuMDkwNC0xLjA5MDRzMS4wOTA0LjQ4ODIgMS4wOTA0IDEuMDkwNGMwIC42MDIyLS40ODgyIDEuMDkwNC0xLjA5MDQgMS4wOTA0eiIvPjwvc3ZnPg%3D%3D"></a>
    <img alt="Trino" src="https://img.shields.io/badge/Trino-DD00A1.svg?style=flat-square&amp;logo=trino&amp;logoColor=white">
    <img alt="PostgreSQL" src="https://img.shields.io/badge/PostgreSQL-4169E1.svg?style=flat-square&amp;logo=postgresql&amp;logoColor=white">
    <a href="#power-bi"><img alt="Power BI" src="https://img.shields.io/badge/Power%20BI-F2C811.svg?style=flat-square&amp;logo=data:image/svg%2Bxml;base64,PHN2ZyB4bWxucz0iaHR0cDovL3d3dy53My5vcmcvMjAwMC9zdmciIHZpZXdCb3g9IjAgMCAyNCAyNCI%2BPHBhdGggZmlsbD0iIzIzMUYyMCIgZD0iTTEwIDEyYTEgMSAwIDAgMSAxIDF2MTFINGExIDEgMCAwIDEtMS0xVjEzYTEgMSAwIDAgMSAxLTFoNlptLTItLjVWN2ExIDEgMCAwIDEgMS0xaDZhMSAxIDAgMCAxIDEgMXYxN2gtNC41VjEzYTEuNSAxLjUgMCAwIDAtMS41LTEuNUg4Wm01LTZWMWExIDEgMCAwIDEgMS0xaDZhMSAxIDAgMCAxIDEgMXYyMmExIDEgMCAwIDEtMSAxaC0zLjVWN0ExLjUgMS41IDAgMCAwIDE1IDUuNWgtMloiLz48L3N2Zz4%3D"></a>
  </p>
  <p>
    <img alt="Docker Compose" src="https://img.shields.io/badge/Docker%20Compose-2496ED.svg?style=flat-square&amp;logo=docker&amp;logoColor=white">
    <img alt="GNU Make" src="https://img.shields.io/badge/GNU%20Make-A42E2B.svg?style=flat-square&amp;logo=gnu&amp;logoColor=white">
    <img alt="Git" src="https://img.shields.io/badge/Git-F03C2E.svg?style=flat-square&amp;logo=git&amp;logoColor=white">

  </p>
  <p>
    <img alt="pytest" src="https://img.shields.io/badge/pytest-0A9EDC.svg?style=flat-square&amp;logo=pytest&amp;logoColor=white">
    <img alt="pre-commit" src="https://img.shields.io/badge/pre-commit-FAB040.svg?style=flat-square&amp;logo=precommit&amp;logoColor=231F20">
    <img alt="Ruff" src="https://img.shields.io/badge/Ruff-D7FF64.svg?style=flat-square&amp;logo=ruff&amp;logoColor=231F20">
    <img alt="Mermaid" src="https://img.shields.io/badge/Mermaid-FF3670.svg?style=flat-square&amp;logo=mermaid&amp;logoColor=white">
    <a href="LICENSE"><img alt="Apache 2.0" src="https://img.shields.io/badge/Apache%202.0-7C297D.svg?style=flat-square&amp;logo=apache&amp;logoColor=white"></a>
  </p>
  <p><a href="#run-bitcoinoo">Run locally</a> · <a href="#architecture">Architecture</a> · <a href="#power-bi">Power BI</a> · <a href="#configuration">Configuration</a></p>
</div>

---

## The problem

Market analysts need to compare what BTC/USDT is doing now with what it did before using the same measures. Binance provides those observations through two sources. The WebSocket sends updates before a candle closes, while historical archives deliver completed candles in bulk. The sources also use different timestamp units. Combining them directly makes it easy to count a second twice, include unfinished candles, or compare different time windows.

Bitcoinoo turns both feeds into **one closed candle per UTC opening second**. The shared Silver table gives dbt a consistent input for order-flow imbalance, momentum, and realized volatility. Analysts can query the resulting Gold tables in Trino and explore them in Power BI using UTC or Cairo time.

| Source behavior | How Bitcoinoo handles it |
| --- | --- |
| Live candles can update before the second closes. | The live ingestion path keeps closed candles. |
| Archives and live messages encode timestamps at different resolutions. | Spark aligns both sources to UTC second boundaries and preserves decimal price and volume values. |
| Historical reprocessing can overlap with live ingestion. | Both paths merge into the same Silver table using the candle key. |

## Architecture

![Bitcoinoo End-to-End Big Data Lakehouse Architecture](docs/architecture_diagrams/02_architecture_diagram.drawio.svg)

*Architecture artifacts: [Editable draw.io source](docs/architecture_diagrams/02_architecture_diagram.drawio) · [Vector SVG](docs/architecture_diagrams/02_architecture_diagram.svg) · [High-res PNG](docs/architecture_diagrams/02_architecture_diagram.png)*

Bitcoinoo follows a unified Lambda-to-Lakehouse design: the **Speed layer** streams closed 1-second Binance WebSocket candles through Kafka and Spark Structured Streaming, while the **Batch layer** pulls and SHA-256-verifies Binance Vision historical archives with Airflow and PySpark. Both paths merge into the same Silver Delta Lake table across **local (`./data`)** or **[Azure ADLS Gen2 (`abfss://`)](docs/azure_deployment_guide.md)** storage, feeding Trino, dbt Core + Astronomer Cosmos, dbt MetricFlow, and Power BI.

### Airflow Orchestration & Latest DAGs

- **`daily_btc_batch_and_dbt`** — Orchestrates Binance Vision archive extraction, PySpark Silver Delta `MERGE` + `OPTIMIZE`/`VACUUM`, Trino table registration, and the expanded **Astronomer Cosmos `DbtTaskGroup`** (`dim_date`, `dim_time`, `dim_market_regime`, `stg_binance_klines_1s`, `fct_btc_klines_1s`, `metricflow_time_spine`, and `dbt` data-quality tests).

  ![Airflow daily_btc_batch_and_dbt DAG with Astronomer Cosmos](docs/screenshots/airflow_daily_btc_batch_and_dbt.jpg)

- **`streaming_btc_incremental_and_dbt`** — Runs every minute (`* * * * *`) to verify live Silver Delta readiness, register Silver in Trino, execute incremental `MERGE` into Gold (`700s` lookback + `360s` warm-up carry-over), and validate Gold freshness.

  ![Airflow streaming_btc_incremental_and_dbt 1-Minute Incremental DAG](docs/screenshots/airflow_streaming_btc_incremental_and_dbt.png)

<details>
<summary><strong>ELT task flow and Airflow orchestration</strong></summary>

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

</details>



## Data Modeling

### Star schema

![Gold star schema with UTC and Cairo date and time dimensions](docs/architecture_diagrams/01_star_schema.drawio.svg)

| Model | Purpose |
| --- | --- |
| `fct_btc_klines_1s` | One closed BTC/USDT candle per UTC opening second, with OHLCV, log returns, 14-second RSI, 60-second realized volatility, and taker imbalance. |
| `dim_date` | Calendar attributes for the fact's UTC `date_utc_key` and Cairo `date_eg_key`. |
| `dim_time` | Second-of-day attributes for the fact's UTC `time_utc_key` and Cairo `time_eg_key`. |
| `dim_market_regime` | Market classifications for momentum, volatility, taker imbalance, and candle range. |

The Silver staging model, `stg_binance_klines_1s`, feeds the Gold fact. Silver stores prices and volumes as `DECIMAL(18, 8)` and partitions the underlying Delta table by UTC year and month. [Gold data dictionary](docs/gold_data_dictionary.md)

## Power BI

The redesigned 3-page dark Power BI report (`BitcoinooCryptoDark` theme in the data-free template [BTC.pbit](dashboard/BTC.pbit)) connects directly to the Gold Star Schema with synchronized Date, Hour (UTC), and Volatility Regime slicers and a one-click Reset Filters button.

| Executed Trades | Total Trading Value (USDT) | Base Volume (BTC) | Taker Buy Pressure | Average 14s RSI | Avg 60s Realized Volatility |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 394M | \$151.95bn | 2.28M | 49.52% | 49.88 | 0.00043 |

### Page 1 — Overview
Spot Price (`$45.47K` close vs `$78.58K` open), Execution Activity (`394M` trades, `0.0058` avg trade size), RSI Status (`49.9 Neutral`), Buy Pressure Ratio gauge (`49.5%`), Hourly Price Trajectory (drillable to Minute), Buy vs. Sell Order Flow, Trades by Volatility Regime donut, 60s Realized Volatility, and 14s RSI Momentum.

![Bitcoinoo Power BI Overview Page](docs/screenshots/powerbi_overview.jpg)

### Page 2 — Price & Volume
Close vs. Open Price Trajectory (Date → Hour → Minute drill-down), Buy vs. Sell Volume by Imbalance Regime (`Heavy Buying` through `Heavy Selling`), and a Day × Hour (UTC) Trading Activity Heatmap.

![Bitcoinoo Power BI Price and Volume Page](docs/screenshots/powerbi_price_volume.jpg)

### Page 3 — Volatility & Regimes
14s RSI Momentum with Overbought (`70.0`) and Oversold (`30.0`) bands, 60s Rolling Realized Volatility, Trades by RSI Regime, a Volatility Regime × Spread Category matrix, and a Tail Risk Matrix (`is_volatility_spike` × `extreme_wick_flag`).

![Bitcoinoo Power BI Volatility and Regimes Page](docs/screenshots/powerbi_volatility_regimes.jpg)

## Run Bitcoinoo

### Start the local stack

Use Linux or WSL2 with Git, GNU Make, Python 3.11 in an active virtual environment, and Docker with Compose v2. Run from the repository root:

```bash
make init && make build && make up-full
```

`make init` prepares `.env`, local data directories, and development dependencies. `make build` builds the images for the full stack. `make up-full` starts the services.

### Load and validate data

- **Historical data** — Open Airflow using the credentials in `.env`. Trigger `download_binance_btcusdt_historical` with a small date range that has published archives, such as `{"start_date":"2026-11-01","end_date":"2026-11-01"}`. After the download, check `daily_btc_batch_and_dbt` for the Spark and dbt run. Trigger it manually if a downstream run has not started.
- **Live data** — Start the WebSocket producer alongside the full stack:

  ```bash
  docker compose --profile full-stack up -d --build kafka-producer
  ```

- **Check the stack** — Use `docker compose --profile full-stack ps -a` for service status, `make logs` for logs, and Trino to query `delta.gold.fct_btc_klines_1s` after the Gold run completes.

### Configuration

`make init` copies [`.env.example`](.env.example) to `.env` on first setup. Edit `.env` to configure your deployment.

| Environment variables | Purpose |
| --- | --- |
| `AIRFLOW_ADMIN_USER`, `AIRFLOW_ADMIN_PASSWORD`, `FERNET_KEY` | Airflow login and encryption settings. Set deployment-specific credentials and generate a fresh Fernet key for a shared or cloud VM instance. |
| `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_DB` | Airflow metadata database. Set a deployment-specific password on shared instances. |
| `KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_TOPIC` | Internal Kafka endpoint and candle topic. |
| `CHECKPOINT_DIR`, `STREAM_TRIGGER_INTERVAL`, `KAFKA_MAX_OFFSETS_PER_TRIGGER` | Spark checkpoint storage, micro-batch interval, and maximum Kafka offsets per trigger. |
| `SPARK_WORKER_MEMORY`, `SPARK_WORKER_CORES` | Spark worker resources on the host. |
| `TRINO_HOST`, `TRINO_PORT` | Trino address used from inside Docker. |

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

The VM runs the same Compose stack and stores Delta data under the checkout's `data/` directory. From your own machine, supply your local SSH private-key path, the VM username, and its public IP. This VM setup needs no cloud storage keys in `.env`.

```bash
ssh -i id_rsa -N -L 8080:localhost:8080 -L 8085:localhost:8085 "<username>@<public_ip>"
```

Keep the tunnel open and browse to [Airflow on localhost:8085](http://localhost:8085). Airflow listens on `8080` inside its container, and Compose publishes it on `8085` on the VM. The extra `8080` forward is useful when a service also listens on that port on the VM. To reach Trino through the same tunnel, add `-L 8082:localhost:8082` before the SSH destination.

## Data Quality and Testing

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

## Engineering Skills Demonstrated

- **Streaming ingestion** — Consume Binance WebSocket events through Kafka and use Spark checkpoints to resume processing.
- **Historical ingestion** — Download and verify Binance Vision archives, then normalize historical and live candles to the same Silver schema.
- **Lakehouse design** — Partition Delta Lake tables by time and merge candle records by key so retries can update existing rows.
- **Dimensional modeling** — Build a one-second Gold fact and reusable date and time dimensions for UTC and Cairo analysis.
- **Orchestration and testing** — Coordinate ingestion, table registration, and dbt transformations with Airflow. Validate data with SQL assertions and pipeline behavior with Python tests.
- **Analytics delivery** — Use Power BI to explore trading activity, taker imbalance, price momentum, and realized volatility.

## Authors

| Member | GitHub |
| :--- | :--- |
| **Anas** | [@Gon20000](https://github.com/Gon20000)
| **Youssef** | [@youssef-213](https://github.com/youssef-213)
| **Sabry Mahmoud** | [@sabry1969](https://github.com/sabry1969)
| **Ahmed Maghrabi** | [@ahmedmaghrabi28](https://github.com/ahmedmaghrabi28)
| **Ziad Reda** | [@ZiaddRedaa](https://github.com/ZiaddRedaa)
## License

Bitcoinoo is licensed under the Apache License 2.0. See the repository's [LICENSE](LICENSE) file for the full terms.
