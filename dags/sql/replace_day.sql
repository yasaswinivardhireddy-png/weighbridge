-- Replaces one day in BigQuery with the day that was published in the lake, in a single transaction.
-- BigQuery reads the lake through BigLake, so nothing is exported or loaded.
MERGE retail.sales AS t
USING (
  SELECT event_id, sale_date, sale_ts, store_id, item_id, channel, quantity, net_amount, loyalty_email
  FROM `{{ lake }}.retail.sales`
  WHERE sale_date = DATE '{{ ds }}'
) AS s
ON FALSE
WHEN NOT MATCHED BY SOURCE AND t.sale_date = DATE '{{ ds }}' THEN DELETE
WHEN NOT MATCHED BY TARGET THEN
  INSERT (event_id, sale_date, sale_ts, store_id, item_id, channel, quantity, net_amount, loyalty_email)
  VALUES (event_id, sale_date, sale_ts, store_id, item_id, channel, quantity, net_amount, loyalty_email)
