-- Fourth quarter by region.
SELECT st.region, SUM(s.net_amount) AS revenue
FROM retail.sales AS s
JOIN retail.stores AS st USING (store_id)
WHERE EXTRACT(QUARTER FROM s.sale_date) = 4 AND EXTRACT(YEAR FROM s.sale_date) = 2026
GROUP BY st.region
ORDER BY st.region
