# Gold Layer Data Dictionary

## Overview
The Gold Layer is the business-level data representation, structured to support analytical and reporting use cases. It consists of **dimension tables** and **fact tables** for specific business metrics.

---

### 1. **dim_date**
- **Purpose:** Stores calendar date attributes supporting multi-timezone analysis (UTC and Cairo local time) and temporal aggregations.
- **Columns:**

| Column Name      | Data Type     | Description                                                                                   |
|------------------|---------------|-----------------------------------------------------------------------------------------------|
| date_key         | INT           | Surrogate key uniquely identifying each date record in the dimension table (e.g., 20240101).  |
| calendar_date    | DATE          | The calendar date, formatted as YYYY-MM-DD (e.g., 2024-01-01).                                |
| day_of_week      | INT           | The numeric day of the week (e.g., 1 for Monday, 7 for Sunday).                               |
| day_name         | NVARCHAR(50)  | The full name of the weekday (e.g., 'Monday', 'Sunday').                                      |
| day_of_month     | INT           | The day of the month as an integer value (e.g., 15).                                          |
| month_of_year    | INT           | The month of the year as a numeric value (e.g., 12).                                          |
| month_name       | NVARCHAR(50)  | The full name of the calendar month (e.g., 'January', 'December').                            |
| quarter          | INT           | The calendar quarter of the year (e.g., 1, 2, 3, 4).                                          |
| year             | INT           | The four-digit calendar year (e.g., 2024).                                                    |
| is_weekend       | BOOLEAN       | Indicates whether the date falls on a weekend (e.g., 'TRUE', 'FALSE').                        |

---

### 2. **dim_time**
- **Purpose:** Provides second-level granular time dimension (86,400 seconds per day) to support ultra-high-frequency time-of-day analytics.
- **Columns:**

| Column Name      | Data Type     | Description                                                                                   |
|------------------|---------------|-----------------------------------------------------------------------------------------------|
| time_key         | INT           | Surrogate key uniquely identifying each second of the day in the dimension table (e.g., 143005). |
| time_of_day      | NVARCHAR(50)  | The time of day in 24-hour format, formatted as HH:MM:SS (e.g., '14:30:05').                  |
| hour_of_day      | INT           | The hour component of the timestamp in 24-hour format (e.g., 14).                             |
| minute_of_hour   | INT           | The minute component of the hour (e.g., 30).                                                  |
| second_of_minute | INT           | The second component of the minute (e.g., 5).                                                 |

---

### 3. **dim_market_regime**
- **Purpose:** Provides technical indicators and market regime classifications to categorize trading conditions and market states.
- **Columns:**

| Column Name          | Data Type     | Description                                                                                   |
|----------------------|---------------|-----------------------------------------------------------------------------------------------|
| market_regime_key    | INT           | Surrogate key uniquely identifying each market regime combination in the dimension table.     |
| rsi_regime           | NVARCHAR(50)  | The classification of market momentum based on RSI: Overbought (rsi >= 70), Bullish (55 < rsi < 70), Neutral (45 <= rsi <= 55), Bearish (30 < rsi < 45), Oversold (rsi <= 30). |
| imbalance_regime     | NVARCHAR(50)  | Categorization of order flow imbalance ratio into defined intervals: Heavy Buying (imbalance > +0.50), Moderate Buying (+0.15 < imbalance <= +0.50), Neutral (-0.15 <= imbalance <= +0.15), Moderate Selling (-0.50 <= imbalance < -0.15), Heavy Selling (imbalance < -0.50). |
| volatility_regime    | NVARCHAR(50)  | The classification of market volatility: Extreme (vol > 0.015), High (vol > 0.008), Moderate (vol > 0.003), Low / Squeeze (vol <= 0.003). |
| spread_category      | NVARCHAR(50)  | The category of the candlestick price spread: Wide (spread > 20.00 USDT), Normal (5.00 <= spread <= 20.00 USDT), Compressed (spread < 5.00 USDT). |
| is_volatility_spike  | BOOLEAN       | Indicates whether an abnormal volatility spike occurred (realized_vol_60s > 2.5 * MA(vol_60s, 300s)). |
| extreme_wick_flag    | BOOLEAN       | Indicates whether the candle has an extreme noise wick requiring cleaning: TRUE when candle_spread > 5 * ABS(close - open) AND candle_spread > 3 * MA(candle_spread, 300s). |

---

### 4. **fct_btc_klines_1s**
- **Purpose:** Stores 1-second grain transactional and analytical candlestick metrics for Bitcoin market analysis (Delta Lake incremental model merged on `fact_key` and partitioned monthly by `year_month`).
- **Columns:**

| Column Name                     | Data Type        | Description                                                                                   |
|---------------------------------|------------------|-----------------------------------------------------------------------------------------------|
| fact_key                        | BIGINT           | Surrogate key uniquely identifying each 1-second candle record in the fact table.             |
| date_utc_key                    | INT              | Surrogate key linking the candle record to the date dimension table using UTC date.           |
| date_eg_key                     | INT              | Surrogate key linking the candle record to the date dimension table using Cairo local date.   |
| time_utc_key                    | INT              | Surrogate key linking the candle record to the time dimension table using UTC time.           |
| time_eg_key                     | INT              | Surrogate key linking the candle record to the time dimension table using Cairo local time.   |
| market_regime_key               | INT              | Surrogate key linking the candle record to the market regime dimension table.                 |
| open                            | DECIMAL(18, 8)   | The opening price of BTC/USDT at the start of the 1-second candle (e.g., 65000.50000000).      |
| high                            | DECIMAL(18, 8)   | The highest traded price of BTC/USDT during the 1-second candle (e.g., 65010.25000000).       |
| low                             | DECIMAL(18, 8)   | The lowest traded price of BTC/USDT during the 1-second candle (e.g., 64995.00000000).        |
| close                           | DECIMAL(18, 8)   | The closing price of BTC/USDT at the end of the 1-second candle (e.g., 65005.10000000).        |
| log_return                      | DECIMAL(18, 8)   | The logarithmic return from the previous 1-second candle (e.g., 0.00007076).                  |
| candle_spread                   | DECIMAL(18, 8)   | The price spread of the candle, calculated as high minus low in USDT (e.g., 15.25000000).      |
| volume                          | DECIMAL(18, 8)   | The total volume of base asset (BTC) traded during the 1-second candle (e.g., 1.45000000).    |
| quote_asset_volume              | DECIMAL(18, 8)   | The total volume of quote asset (USDT) traded during the 1-second candle (e.g., 94250.75000000).|
| number_of_trades                | BIGINT           | The total number of completed trades executed during the 1-second candle (e.g., 42).          |
| taker_buy_base_asset_volume     | DECIMAL(18, 8)   | The volume of BTC bought by market takers executing against ask orders (e.g., 0.85000000).     |
| taker_sell_base_asset_volume    | DECIMAL(18, 8)   | The volume of BTC sold by market takers executing against bid orders (e.g., 0.60000000).     |
| taker_buy_quote_asset_volume    | DECIMAL(18, 8)   | The volume of USDT spent by market takers executing against ask orders (e.g., 55250.00000000). |
| taker_sell_quote_asset_volume   | DECIMAL(18, 8)   | The volume of USDT received by market takers executing against bid orders (e.g., 39000.75000000).|
| avg_trade_size                  | DECIMAL(18, 8)   | The average trade size in BTC per transaction, calculated as volume / trades (e.g., 0.03452381). |
| buy_sell_imbalance              | DECIMAL(18, 8)   | The order flow imbalance ratio between taker buy and taker sell volumes (e.g., 0.17241379).   |
| rsi_14_sec                      | DECIMAL(18, 8)   | The Relative Strength Index calculated over a 14-second rolling window (e.g., 58.45000000).   |
| realized_volatility_60s         | DECIMAL(18, 8)   | The rolling realized volatility of 1-second log returns over 60 seconds (e.g., 0.00421000).   |
| year_month                      | INT              | Monthly Delta Lake partition key in YYYYMM format derived from UTC open_time (e.g., 202611).  |

---

### 5. **metricflow_time_spine**
- **Purpose:** Continuous daily time spine materialized from `dim_date` for dbt MetricFlow (`dbt-core <= 1.8` convention).
- **Columns:**

| Column Name | Data Type | Description                                                      |
|-------------|-----------|------------------------------------------------------------------|
| date_day    | DATE      | Continuous daily calendar date (e.g., 2024-01-01).               |
