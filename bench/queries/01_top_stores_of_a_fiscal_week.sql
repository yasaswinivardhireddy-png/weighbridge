-- Which stores sold the most in fiscal week 43?
SELECT s.store_id, SUM(s.net_amount) AS revenue
FROM retail.sales AS s
JOIN retail.calendar AS c ON s.sale_date = c.date
WHERE c.fiscal_year = 2026 AND c.fiscal_week = 43
GROUP BY s.store_id
ORDER BY revenue DESC, s.store_id
LIMIT 10
