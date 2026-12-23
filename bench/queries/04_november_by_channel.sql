-- What did each channel sell in November 2026?
SELECT channel, SUM(net_amount) AS revenue, COUNT(*) AS lines
FROM retail.sales
WHERE FORMAT_DATE('%Y-%m', sale_date) = '2026-11'
GROUP BY channel
ORDER BY channel
