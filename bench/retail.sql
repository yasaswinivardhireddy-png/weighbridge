-- Synthetic retail warehouse in BigQuery SQL. It runs on BigQuery (also in the free sandbox) and on the emulator.
-- {lines_per_day} is replaced by the loader. Every value comes from a hash, so each run creates the same data.

DROP TABLE IF EXISTS retail.calendar;

CREATE TABLE retail.calendar AS
WITH days AS (
  SELECT date, DATE(year, 1, 29) AS january_29
  FROM UNNEST(GENERATE_DATE_ARRAY('2025-01-01', '2026-12-31')) AS date
  CROSS JOIN UNNEST([2024, 2025, 2026]) AS year
), fiscal AS (
  -- Fiscal weeks run from Saturday to Friday. The year starts on the first Saturday on or after 29 January.
  SELECT date, DATE_ADD(january_29, INTERVAL MOD(7 - EXTRACT(DAYOFWEEK FROM january_29), 7) DAY) AS year_start
  FROM days
), holidays AS (
  SELECT DATE '2025-07-04' AS date, 'Independence Day' AS holiday UNION ALL
  SELECT DATE '2025-11-27', 'Thanksgiving' UNION ALL SELECT DATE '2025-11-28', 'Black Friday' UNION ALL
  SELECT DATE '2025-12-25', 'Christmas' UNION ALL SELECT DATE '2026-07-04', 'Independence Day' UNION ALL
  SELECT DATE '2026-11-26', 'Thanksgiving' UNION ALL SELECT DATE '2026-11-27', 'Black Friday' UNION ALL
  SELECT DATE '2026-12-25', 'Christmas'
), current_year AS (
  SELECT date, MAX(year_start) AS year_start FROM fiscal WHERE year_start <= date GROUP BY date
)
SELECT
  c.date,
  EXTRACT(YEAR FROM year_start) AS fiscal_year,
  DIV(DATE_DIFF(c.date, year_start, DAY), 7) + 1 AS fiscal_week,
  h.holiday,
  h.holiday IS NOT NULL AS is_holiday
FROM current_year AS c
LEFT JOIN holidays AS h ON h.date = c.date;

DROP TABLE IF EXISTS retail.stores;

CREATE TABLE retail.stores AS
SELECT
  store_id,
  CONCAT('Store ', CAST(store_id AS STRING)) AS store_name,
  ['TX', 'FL', 'CA', 'NY', 'OH', 'GA'][OFFSET(MOD(store_id, 6))] AS state,
  ['South', 'South', 'West', 'North', 'North', 'South'][OFFSET(MOD(store_id, 6))] AS region
FROM UNNEST(GENERATE_ARRAY(1, 200)) AS store_id;

DROP TABLE IF EXISTS retail.items;

CREATE TABLE retail.items AS
SELECT
  item_id,
  CONCAT('Item ', CAST(item_id AS STRING)) AS item_name,
  MOD(item_id, 40) + 1 AS dept_id,
  CONCAT('Brand ', CAST(MOD(item_id, 25) AS STRING)) AS brand
FROM UNNEST(GENERATE_ARRAY(1, 2000)) AS item_id;

DROP TABLE IF EXISTS retail.sales;

CREATE TABLE retail.sales
PARTITION BY sale_date
CLUSTER BY store_id, item_id
OPTIONS (require_partition_filter = TRUE) AS
WITH lines AS (
  SELECT
    sale_date,
    line,
    ABS(FARM_FINGERPRINT(CONCAT('store', CAST(sale_date AS STRING), CAST(line AS STRING)))) AS h1,
    ABS(FARM_FINGERPRINT(CONCAT('item', CAST(sale_date AS STRING), CAST(line AS STRING)))) AS h2,
    ABS(FARM_FINGERPRINT(CONCAT('price', CAST(sale_date AS STRING), CAST(line AS STRING)))) AS h3
  FROM UNNEST(GENERATE_DATE_ARRAY('2025-01-01', '2026-12-31')) AS sale_date
  CROSS JOIN UNNEST(GENERATE_ARRAY(1, {lines_per_day})) AS line
), picked AS (
  SELECT
    *,
    -- The cube of a uniform number makes low ids much more popular than high ones.
    1 + CAST(FLOOR(200 * POW(MOD(h1, 10007) / 10007, 3)) AS INT64) AS store_id,
    1 + CAST(FLOOR(2000 * POW(MOD(h2, 10007) / 10007, 3)) AS INT64) AS item_id
  FROM lines
)
SELECT
  DATE_DIFF(sale_date, DATE '2025-01-01', DAY) * 1000000 + line AS sale_id,
  sale_date,
  TIMESTAMP_ADD(TIMESTAMP(sale_date), INTERVAL MOD(h3, 86400) SECOND) AS sale_ts,
  store_id,
  item_id,
  MOD(item_id, 40) + 1 AS dept_id,
  ['store', 'pickup', 'delivery'][OFFSET(MOD(h1, 3))] AS channel,
  1 + MOD(h2, 5) AS quantity,
  CAST(ROUND((1 + MOD(h2, 5)) * (100 + MOD(h3, 9900)) / 100, 2) AS NUMERIC) AS net_amount,
  IF(MOD(h3, 3) = 0, CONCAT('member', CAST(MOD(h3, 5000) AS STRING), '@example.com'), NULL) AS loyalty_email
FROM picked;
