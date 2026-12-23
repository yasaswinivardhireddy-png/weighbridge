-- Revenue so far this year, day by day, for one store.
SELECT sale_date, SUM(SUM(net_amount)) OVER (ORDER BY sale_date) AS revenue_to_date
FROM retail.sales
WHERE DATE_TRUNC(sale_date, YEAR) = '2026-01-01' AND store_id = 1
GROUP BY sale_date
ORDER BY sale_date
