-- Large sales on Black Friday.
SELECT sale_id, store_id, item_id, quantity, net_amount
FROM retail.sales
WHERE sale_date = '2026-11-27' AND net_amount > 100
ORDER BY net_amount DESC, sale_id
LIMIT 50
