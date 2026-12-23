-- How much of a department's sales come in December?
SELECT EXTRACT(YEAR FROM sale_date) AS year, dept_id, SUM(net_amount) AS revenue
FROM retail.sales
WHERE EXTRACT(MONTH FROM sale_date) = 12
GROUP BY year, dept_id
ORDER BY year, dept_id
