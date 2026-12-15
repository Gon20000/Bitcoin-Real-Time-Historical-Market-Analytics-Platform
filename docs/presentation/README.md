# BTC/USDT 1-Second Market Analytics — Presentation Master Guide

> **Target Audience:** Technical Data Engineering Evaluation Committee
> **PowerPoint Deck:** [Bitcoinoo_Final_Presentation.pptx](file:///D:/btc-market-analytics/docs/presentation/Bitcoinoo_Final_Presentation.pptx) *(19 Slides with embedded diagrams, screenshots & Egyptian Arabic Speaker Notes in Presenter View)*
> **Full Scripts & Slide Blueprint:** [presentation_blueprint.md](file:///D:/btc-market-analytics/docs/presentation/presentation_blueprint.md)
> **Generator Script:** [build_presentation.py](file:///D:/btc-market-analytics/docs/presentation/build_presentation.py)
> **Presentation Duration:** ~20m spoken + 3–4m Two-Stage Live Demo + Q&A
> **Slide Language:** English | **Delivery Language:** Egyptian Arabic (with exact English technical terms)

---

## 1. Run-of-Show & Speaker Timing (19 Slides Mapped to Sections 1–13)

| Order | Speaker | Slides | Sections Covered | Target Time |
| :---: | :--- | :---: | :--- | :---: |
| 1 | **Gon** | 1–4 | Title, **Sec 1** Problem Overview, **Sec 2** Proposed Solution, Architecture & System Design vs. DuckDB/Postgres | **4m 15s** |
| 2 | **Youssef** | 5 | **Sec 3** Bronze Batch Extraction (List Generation, Duplicates, 10d Grace & Safety Guards) | **1m 45s** |
| 3 | **Sabry** | 6–7 | **Sec 4** PySpark Batch (Bronze Historical Data Dict, Cleaning, `DECIMAL(18,8)`, `--initial-load` vs `MERGE`, `OPTIMIZE`/`VACUUM`) | **2m 30s** |
| 4 | **Gon** | 8 | **Sec 5** Bronze WebSocket Producer (WS vs REST, `tenacity`, backpressure, `SIGTERM`) & Kafka KRaft (24h, 3 partitions) | **1m 30s** |
| 5 | **Ziad** | 9 | **Sec 6** PySpark Structured Streaming (Streaming Bronze Data Dict, Spark vs basic consumer, `(year, month)` `MERGE` & auto-compact) | **1m 30s** |
| 6 | **Ahmed** | 10–12 | **Sec 7** Gold Layer (Star Schema, 360-row carry-over, testing, `tag:full_scan`, `daily_dag` options, Cosmos, Backfill) & **Sec 8** Semantic Layer (dbt Metrics) | **4m 00s** |
| 7 | **Ziad** | 13 | **Sec 9** Power BI Dashboard (`BTC.pbix`, 15 DAX measures) & Solving Azure Cloud BI Hurdle (2 Local Versions) | **1m 15s** |
| 8 | **Ahmed** | 14 | **Sec 9.5** Azure Cloud Migration, ADLS Gen2 Hurdles & Final VM (`Standard_D4s_v5`) Specs | **1m 30s** |
| 9 | **Gon** | 15–16 | **Sec 10** Git/GitHub (`CODEOWNERS`, Issue/PR templates, Kanban), `Makefile`, `docker-compose.yml` & `README.md` | **2m 00s** |
| 10 | **Youssef** | 17 | **Sec 11** Future Enhancements (Bronze `.csv.gz` gzip compression, GitHub Actions CI/CD, Multi-Symbol, ML) | **1m 00s** |
| 11 | **Ziad** | 18 | **Sec 12** Two-Stage Live Demo (Stage 1: Local Sample Run -> Stage 2: Azure-Connected Power BI) | **0m 30s + 3–4m Demo** |
| 12 | **All Team** | 19 | **Sec 13** Thank You & Committee Q&A | **0m 15s + Q&A** |

---

## 2. Two-Stage Live Demo Playbook (3–4 Minutes)

### Pre-Flight Checklist (30 Minutes Before Defense)
- [ ] Start local stack: `make up-full` and verify healthy containers (`docker compose --profile full-stack ps`).
- [ ] Verify live streaming pipeline (`btc-kafka-broker`, `btc-ws-producer`, `spark-streaming-job`) is active (`docker logs --tail 20 btc-ws-producer`).
- [ ] Pre-open **Airflow UI** (`http://localhost:8085`), **Spark Master UI** (`http://localhost:8081`), and **Trino Web UI** (`http://localhost:8082`).
- [ ] Keep **Power BI Desktop (Azure Cloud Edition)** ready to launch with its Azure Cloud Storage / VM Gold connection pre-configured.

### Stage 1 — Local Run on Data Sample (~2 Minutes)
1. **Airflow & Cosmos (`:8085`):** Show the 3 DAGs (`download_binance_btcusdt_historical`, `daily_btc_batch_and_dbt`, `streaming_btc_incremental_and_dbt`). Trigger or inspect a bounded sample run (e.g. `{"start_date":"2026-11-01","end_date":"2026-11-01"}`) and expand `transform_gold_star_schema` (**Astronomer Cosmos `DbtTaskGroup`**).
2. **Speed Layer (`:8081` + logs):** Show `btc-ws-producer` pushing closed candles (`k.x == True`) and Spark Streaming processing 5s micro-batches.
3. **Trino Zero-Copy SQL (`:8082`):** Run:
   ```sql
   SELECT
       d.calendar_date,
       r.volatility_regime,
       r.imbalance_regime,
       COUNT(*) AS seconds_count,
       ROUND(AVG(f.rsi_14_sec), 2) AS avg_rsi,
       ROUND(SUM(f.quote_asset_volume), 2) AS total_usdt_volume
   FROM delta.gold.fct_btc_klines_1s f
   JOIN delta.gold.dim_date d ON f.date_utc_key = d.date_key
   JOIN delta.gold.dim_market_regime r ON f.market_regime_key = r.market_regime_key
   GROUP BY 1, 2, 3
   ORDER BY 1 DESC, 6 DESC
   LIMIT 10;
   ```

### Stage 2 — Launch Power BI Connected to Azure Cloud Storage (~1.5 Minutes)
1. Open the **Azure Cloud-Connected Power BI Desktop** `.pbix` file.
2. Walk through the KPI cards (`Total Trades`, `Buy Pressure %`, `Average RSI`, `Total Trading Value`, `Closing Price`, `Price Change %`), `Bitcoin Price`, `Buy VS Sell Volume`, `Market Volatility`, and `RSI Momentum`.
3. Click a `dimMarketRegime` slicer (e.g. `Overbought` or `Extreme` volatility) and an hour/date filter to demonstrate live cross-filtering against the Azure-backed dataset.

---

## 3. Adding Screenshots & Regenerating the Deck

Slides **15 & 16** automatically detect screenshots placed in `docs/presentation/screenshots/`:
- `github_kanban.png`
- `github_pr_template.png`
- `github_codeowners.png`
- `pytest_lint_checks.png`
- `github_readme_docker.png`

Drop those screenshots into `docs/presentation/screenshots/` and regenerate [Bitcoinoo_Final_Presentation.pptx](file:///D:/btc-market-analytics/docs/presentation/Bitcoinoo_Final_Presentation.pptx) anytime:

```bash
python docs/presentation/build_presentation.py
```

---

## 4. Committee Q&A Preparation

Review [qa_defense_guide.md](file:///D:/btc-market-analytics/docs/presentation/qa_defense_guide.md) before the defense for 16 technical Q&A cards mapped to primary owners and codebase evidence.
