-- Units per department on the most recent holiday.
SELECT dept_id, SUM(quantity) AS units
FROM retail.sales
WHERE sale_date = (SELECT MAX(date) FROM retail.calendar WHERE is_holiday AND date < '2026-12-01')
GROUP BY dept_id
ORDER BY dept_id
