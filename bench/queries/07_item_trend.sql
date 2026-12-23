-- Daily sales of one item over 90 days.
SELECT sale_date, SUM(quantity) AS units, SUM(net_amount) AS revenue
FROM retail.sales
WHERE sale_date BETWEEN DATE_SUB(DATE '2026-11-27', INTERVAL 89 DAY) AND DATE '2026-11-27' AND item_id = 7
GROUP BY sale_date
ORDER BY sale_date
