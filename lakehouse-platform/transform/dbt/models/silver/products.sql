with ranked as (
    select *,
           row_number() over (partition by product_id order by updated_at desc, _ingested_at desc) as rn
    from {{ source('bronze', 'products') }}
)
select
    trim(product_id)               as product_id,
    trim(product_name)             as product_name,
    upper(trim(product_category))  as product_category,
    fee_rate,
    updated_at                     as source_updated_at
from ranked
where rn = 1
