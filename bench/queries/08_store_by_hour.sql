-- When is store 1 busy in the week of Black Friday?
SELECT EXTRACT(HOUR FROM sale_ts) AS hour, COUNT(*) AS lines, SUM(net_amount) AS revenue
FROM retail.sales
WHERE sale_date BETWEEN '2026-11-23' AND '2026-11-29' AND store_id = 1
GROUP BY hour
ORDER BY hour
