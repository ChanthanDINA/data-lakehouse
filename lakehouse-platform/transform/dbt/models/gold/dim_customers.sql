-- Customer dimension for analytics: no contact details or national id (data minimisation).
select
    customer_id,
    full_name,
    city,
    segment,
    case
        when date_diff('year', date_of_birth, current_date) < 25 then '18-24'
        when date_diff('year', date_of_birth, current_date) < 35 then '25-34'
        when date_diff('year', date_of_birth, current_date) < 50 then '35-49'
        when date_diff('year', date_of_birth, current_date) < 65 then '50-64'
        else '65+'
    end                                                as age_band,
    registration_date,
    date_diff('day', registration_date, current_date)  as tenure_days
from {{ ref('customers') }}
