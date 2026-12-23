-- How does fiscal week 43 compare with the same week last year, by store?
SELECT
  s.store_id,
  SUM(IF(c.fiscal_year = 2026, s.net_amount, 0)) AS this_year,
  SUM(IF(c.fiscal_year = 2025, s.net_amount, 0)) AS last_year
FROM retail.sales AS s
JOIN retail.calendar AS c ON s.sale_date = c.date
WHERE c.fiscal_week = 43 AND c.fiscal_year IN (2025, 2026)
GROUP BY s.store_id
ORDER BY s.store_id
