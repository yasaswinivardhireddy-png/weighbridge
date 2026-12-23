-- One row of booleans. The task fails unless all of them are true.
WITH lake AS (
  SELECT COUNT(*) AS lines, COALESCE(SUM(net_amount), 0) AS revenue
  FROM `{{ lake }}.retail.sales` WHERE sale_date = DATE '{{ ds }}'
), warehouse AS (
  SELECT COUNT(*) AS lines, COALESCE(SUM(net_amount), 0) AS revenue
  FROM retail.sales WHERE sale_date = DATE '{{ ds }}'
)
SELECT warehouse.lines > 0 AS has_sales, warehouse.lines = lake.lines AS same_lines, warehouse.revenue = lake.revenue AS same_revenue
FROM warehouse CROSS JOIN lake
