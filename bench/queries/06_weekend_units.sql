-- Units sold on weekends in October 2026.
SELECT sale_date, SUM(quantity) AS units
FROM retail.sales
WHERE sale_date BETWEEN '2026-10-01' AND '2026-10-31' AND EXTRACT(DAYOFWEEK FROM sale_date) IN (1, 7)
GROUP BY sale_date
ORDER BY sale_date
