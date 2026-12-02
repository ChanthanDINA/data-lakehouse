-- Rows that failed validation, kept for data stewards to investigate and fix upstream.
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
    reject_reason,
    _batch_id     as batch_id,
    _ingested_at  as ingested_at
from {{ ref('transactions_validated') }}
where reject_reason is not null
