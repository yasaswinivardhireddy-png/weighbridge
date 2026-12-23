-- How did each department do on Black Friday, year by year?
SELECT EXTRACT(YEAR FROM s.sale_date) AS year, s.dept_id, SUM(s.net_amount) AS revenue, SUM(s.quantity) AS units
FROM retail.sales AS s
JOIN retail.calendar AS c ON s.sale_date = c.date
WHERE c.holiday = 'Black Friday'
GROUP BY year, s.dept_id
ORDER BY year, s.dept_id
