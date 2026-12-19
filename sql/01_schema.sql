-- Staging keeps the raw file exactly as received (all VARCHAR), so a bad
-- transform can always be replayed from staging without re-reading the CSV.
CREATE TABLE IF NOT EXISTS staging_orders (
    batch_id     VARCHAR NOT NULL,
    source_file  VARCHAR NOT NULL,
    row_number   INTEGER NOT NULL,
    order_id     VARCHAR,
    customer_id  VARCHAR,
    order_date   VARCHAR,
    city         VARCHAR,
    product      VARCHAR,
    quantity     VARCHAR,
    unit_price   VARCHAR,
    status       VARCHAR,
    updated_at   VARCHAR
);

-- Clean table: typed, validated, one row per order_id (the business key).
CREATE TABLE IF NOT EXISTS clean_orders (
    order_id    VARCHAR PRIMARY KEY,
    customer_id VARCHAR NOT NULL,
    order_date  DATE NOT NULL,
    city        VARCHAR NOT NULL,
    product     VARCHAR NOT NULL,
    quantity    INTEGER NOT NULL,
    unit_price  DECIMAL(10, 2) NOT NULL,
    status      VARCHAR NOT NULL,
    updated_at  TIMESTAMP NOT NULL
);

-- One row per file per run: what was read, inserted, updated, skipped.
CREATE TABLE IF NOT EXISTS etl_run_log (
    run_id          VARCHAR NOT NULL,
    started_at      TIMESTAMP NOT NULL,
    source_file     VARCHAR NOT NULL,
    file_sha256     VARCHAR NOT NULL,
    rows_read       INTEGER NOT NULL,
    rows_inserted   INTEGER NOT NULL,
    rows_updated    INTEGER NOT NULL,
    rows_unchanged  INTEGER NOT NULL,
    rows_invalid    INTEGER NOT NULL,
    rows_duplicate  INTEGER NOT NULL,
    status          VARCHAR NOT NULL
);
