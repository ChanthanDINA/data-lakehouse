-- Latest version of every customer, standardised. Contains PII (masked by Trino policies for non-engineers).
with ranked as (
    select *,
           row_number() over (partition by customer_id order by updated_at desc, _ingested_at desc) as rn
    from {{ source('bronze', 'customers') }}
)
select
    trim(customer_id)                       as customer_id,
    trim(full_name)                         as full_name,
    lower(trim(email))                      as email,
    trim(phone)                             as phone,
    trim(national_id)                       as national_id,
    date_of_birth,
    trim(city)                              as city,
    upper(trim(segment))                    as segment,
    registration_date,
    updated_at                              as source_updated_at,
    _batch_id                               as last_batch_id
from ranked
where rn = 1
