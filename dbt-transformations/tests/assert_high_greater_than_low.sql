SELECT
    fact_key,
    high,
    low
FROM {{ ref('fct_btc_klines_1s') }}
WHERE high < low
{% if not var('full_test', false) %}
  AND year_month >= CAST(DATE_FORMAT(CURRENT_DATE - INTERVAL '2' DAY, '%Y%m') AS INTEGER)
  AND date_utc_key >= CAST(DATE_FORMAT(CURRENT_DATE - INTERVAL '2' DAY, '%Y%m%d') AS INTEGER)
{% endif %}
