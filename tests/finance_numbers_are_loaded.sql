{{ config(severity='warn') }}
-- With no Finance rows the comparison has nothing to compare and would pass silently. Expected after batch 1.
select 'finance_daily_revenue is empty' as problem
from (select count(*) as row_count from {{ source('raw', 'finance_daily_revenue') }})
where row_count = 0
