-- Completeness control: bronze = silver + quarantine (per unique transaction key).
with bronze as (select count(distinct transaction_id) as n from {{ source('bronze', 'transactions') }}),
     silver as (select count(*) as n from {{ ref('transactions') }}),
     rejected as (select count(*) as n from {{ ref('transactions_rejected') }})
select bronze.n as bronze_rows, silver.n as silver_rows, rejected.n as rejected_rows
from bronze, silver, rejected
where bronze.n <> silver.n + rejected.n
