SELECT
    fact_key,
    open,
    high,
    low,
    close
FROM {{ ref('fct_btc_klines_1s') }}
WHERE (open <= 0
   OR high <= 0
   OR low <= 0
   OR close <= 0)
{% if not var('full_test', false) %}
  AND year_month >= CAST(DATE_FORMAT(CURRENT_DATE - INTERVAL '2' DAY, '%Y%m') AS INTEGER)
  AND date_utc_key >= CAST(DATE_FORMAT(CURRENT_DATE - INTERVAL '2' DAY, '%Y%m%d') AS INTEGER)
{% endif %}
