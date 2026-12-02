{{ config(properties={"format": "'PARQUET'", "partitioning": "ARRAY['month(transaction_date)']"}) }}
-- Clean, conformed, de-duplicated transactions. Invalid rows go to quarantine.
select
    transaction_id,
    txn_ref,
    customer_id,
    product_id,
    amount,
    currency,
    channel,
    status,
    transaction_ts,
    transaction_date,
    _batch_id as batch_id
from {{ ref('transactions_validated') }}
where reject_reason is null
