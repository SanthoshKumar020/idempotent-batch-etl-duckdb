-- Transform one staged batch into a typed, validated, de-duplicated batch.
-- Placeholders {batch_id} is bound by src/etl.py as a parameter.
-- Rules:
--   * trim whitespace; normalise city casing and status casing
--   * cast types with TRY_CAST so one bad value cannot crash the batch
--   * drop rows that fail validation (counted as rows_invalid by the caller)
--   * if an order_id appears twice in one file, keep the row with the
--     latest updated_at (ties: the later row in the file wins)
CREATE OR REPLACE TEMP TABLE clean_batch AS
WITH typed AS (
    SELECT
        row_number,
        NULLIF(TRIM(order_id), '')              AS order_id,
        NULLIF(TRIM(customer_id), '')           AS customer_id,
        TRY_CAST(TRIM(order_date) AS DATE)      AS order_date,
        UPPER(SUBSTR(TRIM(city), 1, 1))
            || LOWER(SUBSTR(TRIM(city), 2))     AS city,
        TRIM(product)                           AS product,
        TRY_CAST(TRIM(quantity) AS INTEGER)     AS quantity,
        TRY_CAST(TRIM(unit_price) AS DECIMAL(10, 2)) AS unit_price,
        LOWER(TRIM(status))                     AS status,
        TRY_CAST(TRIM(updated_at) AS TIMESTAMP) AS updated_at
    FROM staging_orders
    WHERE batch_id = ?
),
valid AS (
    SELECT *
    FROM typed
    WHERE order_id IS NOT NULL
      AND customer_id IS NOT NULL
      AND order_date IS NOT NULL
      AND city <> ''
      AND product <> ''
      AND quantity > 0
      AND unit_price >= 0
      AND status IN ('placed', 'shipped', 'delivered', 'cancelled')
      AND updated_at IS NOT NULL
),
ranked AS (
    SELECT *,
           ROW_NUMBER() OVER (
               PARTITION BY order_id
               ORDER BY updated_at DESC, row_number DESC
           ) AS rn
    FROM valid
)
SELECT order_id, customer_id, order_date, city, product,
       quantity, unit_price, status, updated_at
FROM ranked
WHERE rn = 1;
