-- Replaces one day in BigQuery with the day that was published in the lake. Readers see the old day until the commit.
-- BigQuery reads the lake through BigLake, so nothing is exported or loaded.
BEGIN TRANSACTION;

DELETE FROM retail.sales WHERE sale_date = DATE '{{ ds }}';

INSERT INTO retail.sales (event_id, sale_date, sale_ts, store_id, item_id, channel, quantity, net_amount, loyalty_email)
SELECT event_id, sale_date, sale_ts, store_id, item_id, channel, quantity, net_amount, loyalty_email
FROM `{{ lake }}.retail.sales`
WHERE sale_date = DATE '{{ ds }}';

COMMIT TRANSACTION;
