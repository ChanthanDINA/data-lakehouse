-- Typed FX rates with a validity window, so every transaction can be converted
-- with the latest rate published on or before its business date.
with typed as (
    select
        cast(rate_date as date)                     as rate_date,
        upper(trim(currency))                       as currency,
        cast(usd_per_unit as decimal(18, 10))       as usd_per_unit,
        source                                      as rate_source,
        _source_file,
        row_number() over (partition by rate_date, upper(trim(currency))
                           order by _ingested_at desc) as rn
    from {{ source('bronze', 'fx_rates') }}
)
select
    rate_date,
    currency,
    usd_per_unit,
    rate_source,
    _source_file as source_file,
    rate_date as valid_from,
    coalesce(lead(rate_date) over (partition by currency order by rate_date),
             date '9999-12-31')                    as valid_to
from typed
where rn = 1
