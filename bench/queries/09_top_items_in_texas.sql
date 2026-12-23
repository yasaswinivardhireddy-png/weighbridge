-- Best-selling items in Texas over four fiscal weeks.
SELECT s.item_id, i.item_name, SUM(s.quantity) AS units
FROM retail.sales AS s
JOIN retail.calendar AS c ON s.sale_date = c.date
JOIN retail.stores AS st ON s.store_id = st.store_id
JOIN retail.items AS i ON s.item_id = i.item_id
WHERE c.fiscal_year = 2026 AND c.fiscal_week BETWEEN 40 AND 43 AND st.state = 'TX'
GROUP BY s.item_id, i.item_name
ORDER BY units DESC, s.item_id
LIMIT 20
