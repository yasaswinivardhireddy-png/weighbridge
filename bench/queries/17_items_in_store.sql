-- Did these items sell in store 1 in the past week?
SELECT item_id, SUM(quantity) AS units, MAX(sale_date) AS last_sold
FROM retail.sales
WHERE sale_date > DATE_SUB(DATE '2026-12-23', INTERVAL 7 DAY) AND store_id = 1 AND item_id IN (1, 2, 3, 5, 8)
GROUP BY item_id
ORDER BY item_id
