-- Revenue by brand in one department for the quarter.
SELECT i.brand, SUM(s.net_amount) AS revenue
FROM retail.sales AS s
JOIN retail.items AS i USING (item_id)
WHERE s.sale_date >= '2026-08-01' AND s.sale_date < '2026-11-01' AND s.dept_id = 12
GROUP BY i.brand
ORDER BY revenue DESC, i.brand
