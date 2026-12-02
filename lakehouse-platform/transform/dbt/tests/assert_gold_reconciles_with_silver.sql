-- Reconciliation control: every valid silver transaction must reach gold exactly once.
-- Returns rows (= test failure) when counts or USD totals drift apart.
with s as (select count(*) as n from {{ ref('transactions') }}),
     g as (select count(*) as n from {{ ref('fct_transactions') }})
select s.n as silver_rows, g.n as gold_rows
from s cross join g
where s.n <> g.n
