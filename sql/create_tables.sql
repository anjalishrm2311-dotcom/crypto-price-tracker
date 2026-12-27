-- Crypto Price Tracker | Amazon Redshift
-- Run in the dev database (or your chosen database).
-- Recreates the logical column definitions reported by information_schema.
-- Distribution, sort keys, compression, defaults and constraints were not
-- available in the supplied metadata; Redshift's defaults are used.
-- This setup does not delete or overwrite any existing tables or data.

CREATE SCHEMA IF NOT EXISTS crypto;

CREATE TABLE IF NOT EXISTS crypto.fact_prices (
    coin_id     VARCHAR(50),
    symbol      VARCHAR(20),
    name        VARCHAR(100),
    price_usd   DOUBLE PRECISION,
    market_cap  DOUBLE PRECISION,
    volume_24h  DOUBLE PRECISION,
    fetched_at  TIMESTAMP WITHOUT TIME ZONE
);

CREATE TABLE IF NOT EXISTS crypto.agg_daily_prices (
    price_date  DATE,
    coin_id     VARCHAR(50),
    open_price  DOUBLE PRECISION,
    high_price  DOUBLE PRECISION,
    low_price   DOUBLE PRECISION,
    close_price DOUBLE PRECISION,
    avg_volume  DOUBLE PRECISION,
    ma_7d       DOUBLE PRECISION
);

-- Legacy staging table retained for compatibility with the original project.
-- The current hourly DAG loads each hour via a private temporary staging table;
-- the current daily DAG reads fact_prices directly.
CREATE TABLE IF NOT EXISTS crypto.stg_prices (
    coin_id     VARCHAR(50),
    symbol      VARCHAR(20),
    name        VARCHAR(100),
    price_usd   DOUBLE PRECISION,
    market_cap  DOUBLE PRECISION,
    volume_24h  DOUBLE PRECISION,
    fetched_at  TIMESTAMP WITHOUT TIME ZONE
);
