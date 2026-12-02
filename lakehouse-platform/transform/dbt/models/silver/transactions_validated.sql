{{ config(materialized='ephemeral') }}
-- Standardise every bronze transaction and attach a reject_reason (null = valid).
-- Shared by silver.transactions (valid rows) and quarantine.transactions_rejected.
with dedup as (
    select *,
           row_number() over (partition by transaction_id order by _ingested_at desc) as rn
    from {{ source('bronze', 'transactions') }}
),
standardised as (
    select
        transaction_id,
        trim(txn_ref)                                                 as txn_ref,
        trim(customer_id)                                             as customer_id,
        trim(product_id)                                              as product_id,
        amount,
        upper(trim(currency))                                         as currency,
        upper(trim(channel))                                          as channel,
        upper(trim(status))                                           as status,
        transaction_ts,
        cast(transaction_ts at time zone 'Asia/Phnom_Penh' as date)   as transaction_date,
        created_at,
        _batch_id,
        _ingested_at,
        row_number() over (partition by trim(txn_ref) order by transaction_ts, transaction_id) as txn_ref_rank
    from dedup
    where rn = 1
)
select
    s.*,
    case
        when s.amount is null                              then 'MISSING_AMOUNT'
        when s.amount <= 0                                 then 'NON_POSITIVE_AMOUNT'
        when s.currency not in ('USD', 'KHR')              then 'UNSUPPORTED_CURRENCY'
        when s.status not in ('SUCCESS', 'FAILED', 'PENDING') then 'INVALID_STATUS'
        when c.customer_id is null                         then 'UNKNOWN_CUSTOMER'
        when p.product_id is null                          then 'UNKNOWN_PRODUCT'
        when s.txn_ref_rank > 1                            then 'DUPLICATE_TXN_REF'
    end as reject_reason
from standardised s
left join {{ ref('customers') }} c on s.customer_id = c.customer_id
left join {{ ref('products') }}  p on s.product_id  = p.product_id
