-- Revenue per fiscal week, up to Black Friday.
SELECT c.fiscal_week, SUM(s.net_amount) AS revenue
FROM retail.sales AS s
JOIN retail.calendar AS c ON s.sale_date = c.date
WHERE c.fiscal_year = 2026 AND c.date <= '2026-11-27'
GROUP BY c.fiscal_week
ORDER BY c.fiscal_week
