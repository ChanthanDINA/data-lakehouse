-- Monthly performance by city and channel (row-filtered by city for branch managers).
select
    date_trunc('month', transaction_date)                          as transaction_month,
    city,
    channel,
    count(*)                                                       as transaction_count,
    count_if(is_successful)                                        as successful_count,
    round(cast(count_if(is_successful) as double) / count(*), 4)   as success_rate,
    sum(case when is_successful then amount_usd else 0 end)        as successful_amount_usd,
    round(avg(amount_usd), 2)                                      as avg_amount_usd,
    count(distinct customer_id)                                    as active_customers
from {{ ref('fct_transactions') }}
group by 1, 2, 3
