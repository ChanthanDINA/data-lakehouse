{{ config(properties={"format": "'PARQUET'", "partitioning": "ARRAY['month(transaction_date)']"}) }}
-- Transaction fact at one row per valid transaction, converted to USD.
select
    t.transaction_id,
    t.txn_ref,
    t.transaction_date,
    t.transaction_ts,
    t.customer_id,
    c.city,
    c.segment,
    t.product_id,
    p.product_category,
    t.channel,
    t.status,
    t.status = 'SUCCESS'                                          as is_successful,
    t.currency,
    t.amount                                                      as amount_original,
    fx.usd_per_unit,
    cast(round(t.amount * fx.usd_per_unit, 2) as decimal(14, 2))  as amount_usd,
    cast(round(t.amount * fx.usd_per_unit * p.fee_rate, 2) as decimal(14, 2)) as fee_usd
from {{ ref('transactions') }} t
join {{ ref('customers') }} c on t.customer_id = c.customer_id
join {{ ref('products') }}  p on t.product_id  = p.product_id
left join {{ ref('fx_rates') }} fx
       on fx.currency = t.currency
      and t.transaction_date >= fx.valid_from
      and t.transaction_date <  fx.valid_to
