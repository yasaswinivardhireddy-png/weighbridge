-- Holiday revenue of one store.
SELECT sale_date, SUM(net_amount) AS revenue
FROM retail.sales
WHERE store_id = 1 AND sale_date IN (SELECT date FROM retail.calendar WHERE is_holiday)
GROUP BY sale_date
ORDER BY sale_date
