-- ── Gold layer schema ────────────────────────────────────────────────────────

CREATE DATABASE gold_db;
\c gold_db;

-- Daily OHLCV for tracked tickers
CREATE TABLE IF NOT EXISTS stock_prices (
    ticker          TEXT        NOT NULL,
    date            DATE        NOT NULL,
    open            NUMERIC,
    high            NUMERIC,
    low             NUMERIC,
    close           NUMERIC,
    volume          BIGINT,
    pct_change      NUMERIC,   -- daily return %
    sma_20          NUMERIC,
    sma_50          NUMERIC,
    PRIMARY KEY (ticker, date)
);

-- BLS macro series (monthly)
CREATE TABLE IF NOT EXISTS macro_indicators (
    series_id       TEXT        NOT NULL,  -- e.g. CUUR0000SA0 = CPI
    series_label    TEXT,
    year            INT         NOT NULL,
    period          TEXT        NOT NULL,  -- e.g. M01..M12
    date            DATE        NOT NULL,
    value           NUMERIC,
    pct_change_yoy  NUMERIC,
    PRIMARY KEY (series_id, date)
);

-- Joined scatter data: monthly macro vs avg monthly stock return
CREATE TABLE IF NOT EXISTS macro_stock_correlation (
    ticker          TEXT        NOT NULL,
    series_id       TEXT        NOT NULL,
    date            DATE        NOT NULL,  -- month start
    macro_value     NUMERIC,
    macro_pct_yoy   NUMERIC,
    avg_monthly_return NUMERIC,
    PRIMARY KEY (ticker, series_id, date)
);

-- Simple run log
CREATE TABLE IF NOT EXISTS pipeline_runs (
    id              SERIAL PRIMARY KEY,
    dag_id          TEXT,
    run_date        TIMESTAMP DEFAULT NOW(),
    status          TEXT,
    rows_ingested   INT
);
