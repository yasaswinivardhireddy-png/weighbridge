-- The best store of every region in fiscal week 43.
SELECT st.region, s.store_id, SUM(s.net_amount) AS revenue
FROM retail.sales AS s
JOIN retail.stores AS st ON s.store_id = st.store_id
JOIN retail.calendar AS c ON c.date = s.sale_date
WHERE c.fiscal_year = 2026 AND c.fiscal_week = 43
GROUP BY st.region, s.store_id
QUALIFY RANK() OVER (PARTITION BY st.region ORDER BY SUM(s.net_amount) DESC) = 1
ORDER BY st.region, s.store_id
