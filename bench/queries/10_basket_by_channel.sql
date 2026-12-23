-- Average line value by channel in the holiday season.
SELECT channel, ROUND(AVG(net_amount), 4) AS average_line, COUNT(*) AS lines
FROM retail.sales
WHERE sale_date BETWEEN '2026-11-01' AND '2026-12-23'
GROUP BY channel
ORDER BY channel
