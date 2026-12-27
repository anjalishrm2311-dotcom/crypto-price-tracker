-- Crypto Price Tracker | Amazon Redshift
-- All statements in this file are read-only.
-- fetched_at stores the UTC Airflow hourly data-interval start.
-- Run the checks individually in Redshift Query Editor V2.

-- 1A. Latest hourly snapshot: expected 20 records, 20 unique coin IDs,
-- and zero invalid rows. A missing table population returns no row here.
SELECT
    fetched_at,
    COUNT(*) AS total_records,
    COUNT(DISTINCT coin_id) AS unique_coins,
    SUM(
        CASE WHEN coin_id IS NULL OR TRIM(coin_id) = ''
                   OR price_usd IS NULL OR price_usd <= 0
             THEN 1 ELSE 0 END
    ) AS invalid_rows
FROM crypto.fact_prices
WHERE fetched_at = (SELECT MAX(fetched_at) FROM crypto.fact_prices)
GROUP BY fetched_at;

-- 1B. Ingestion history and latest snapshot timestamp.
SELECT
    MIN(fetched_at) AS first_snapshot_utc,
    MAX(fetched_at) AS latest_snapshot_utc,
    COUNT(*) AS total_records,
    COUNT(DISTINCT fetched_at) AS captured_hours,
    COUNT(DISTINCT coin_id) AS distinct_coins_all_time
FROM crypto.fact_prices;

-- 2. Check completeness of each captured hour.
-- Expected: no rows. Missing whole hours are not reported by this check.
SELECT
    fetched_at,
    COUNT(*) AS total_records,
    COUNT(DISTINCT coin_id) AS unique_coins
FROM crypto.fact_prices
GROUP BY fetched_at
HAVING fetched_at IS NULL
    OR COUNT(*) <> 20
    OR COUNT(DISTINCT coin_id) <> 20
ORDER BY fetched_at DESC;

-- 3. Duplicate hourly records. Expected: no rows.
SELECT
    coin_id,
    fetched_at,
    COUNT(*) AS duplicate_count
FROM crypto.fact_prices
GROUP BY coin_id, fetched_at
HAVING COUNT(*) > 1
ORDER BY fetched_at DESC, coin_id;

-- 4. Missing or nonpositive price and missing identity/timestamp.
-- Expected: zero invalid rows.
SELECT COUNT(*) AS invalid_fact_rows
FROM crypto.fact_prices
WHERE coin_id IS NULL OR TRIM(coin_id) = ''
   OR fetched_at IS NULL
   OR price_usd IS NULL OR price_usd <= 0;

-- 5. Duplicate daily aggregation keys. Expected: no rows.
SELECT
    price_date,
    coin_id,
    COUNT(*) AS duplicate_count
FROM crypto.agg_daily_prices
GROUP BY price_date, coin_id
HAVING COUNT(*) > 1
ORDER BY price_date DESC, coin_id;

-- 6. Daily OHLC consistency. Expected: no rows.
SELECT
    price_date,
    coin_id,
    open_price,
    high_price,
    low_price,
    close_price
FROM crypto.agg_daily_prices
WHERE price_date IS NULL
   OR coin_id IS NULL OR TRIM(coin_id) = ''
   OR open_price IS NULL OR high_price IS NULL
   OR low_price IS NULL OR close_price IS NULL
   OR low_price <= 0
   OR high_price < low_price
   OR open_price NOT BETWEEN low_price AND high_price
   OR close_price NOT BETWEEN low_price AND high_price
ORDER BY price_date DESC, coin_id;

-- 7. Missing daily moving averages. Expected: zero.
SELECT COUNT(*) AS missing_moving_averages
FROM crypto.agg_daily_prices
WHERE ma_7d IS NULL;

-- 8. Check that each historical, completed UTC date represented in the
-- hourly or aggregate table has matching coin coverage.
-- Expected: no rows once the corresponding daily DAG runs have completed.
-- A coin can enter or exit the top 20 during a day, so daily counts
-- need not be exactly 20. Today's provisional results are excluded.
WITH fact_keys AS (
    SELECT DISTINCT CAST(fetched_at AS DATE) AS price_date, coin_id
    FROM crypto.fact_prices
    WHERE fetched_at IS NOT NULL AND coin_id IS NOT NULL
),
daily_keys AS (
    SELECT DISTINCT price_date, coin_id
    FROM crypto.agg_daily_prices
    WHERE price_date IS NOT NULL AND coin_id IS NOT NULL
)
SELECT
    COALESCE(f.price_date, a.price_date) AS price_date,
    COALESCE(f.coin_id, a.coin_id) AS coin_id,
    CASE WHEN f.coin_id IS NULL THEN 'Missing hourly facts'
         WHEN a.coin_id IS NULL THEN 'Missing daily aggregate'
    END AS coverage_issue
FROM fact_keys f
FULL OUTER JOIN daily_keys a
    ON f.price_date = a.price_date AND f.coin_id = a.coin_id
WHERE (f.coin_id IS NULL OR a.coin_id IS NULL)
  AND COALESCE(f.price_date, a.price_date) < CAST(GETDATE() AS DATE)
ORDER BY price_date DESC, coin_id;

-- 9. Latest daily metrics for dashboard verification.
SELECT
    price_date,
    coin_id,
    open_price,
    high_price,
    low_price,
    close_price,
    avg_volume,
    ma_7d
FROM crypto.agg_daily_prices
WHERE price_date = (SELECT MAX(price_date) FROM crypto.agg_daily_prices)
ORDER BY coin_id;
