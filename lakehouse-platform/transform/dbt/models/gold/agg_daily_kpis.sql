-- Daily business KPIs (Asia/Phnom_Penh business date).
select
    transaction_date,
    count(*)                                                       as transaction_count,
    count_if(status = 'SUCCESS')                                   as successful_count,
    count_if(status = 'FAILED')                                    as failed_count,
    count_if(status = 'PENDING')                                   as pending_count,
    round(cast(count_if(status = 'SUCCESS') as double) / count(*), 4) as success_rate,
    sum(case when is_successful then amount_usd else 0 end)        as successful_amount_usd,
    sum(case when is_successful then fee_usd else 0 end)           as fee_revenue_usd,
    count(distinct customer_id)                                    as active_customers
from {{ ref('fct_transactions') }}
group by transaction_date
