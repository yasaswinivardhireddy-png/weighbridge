-- Black Friday against the same weekday a year earlier.
SELECT sale_date, COUNT(DISTINCT store_id) AS stores, SUM(net_amount) AS revenue
FROM retail.sales
WHERE sale_date IN (DATE '2026-11-27', DATE_SUB(DATE '2026-11-27', INTERVAL 364 DAY))
GROUP BY sale_date
ORDER BY sale_date
