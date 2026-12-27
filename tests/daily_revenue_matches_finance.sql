-- Fails on any difference from Finance that is not explained, to the cent, in known_revenue_differences.
-- It also fails when an explained difference goes away, so the list cannot go stale.
with finance as (
  select
    order_date,
    payment_method,
    order_count,
    amount
  from {{ source('raw', 'finance_daily_revenue') }}
),

ours as (
  select
    order_date,
    payment_method,
    order_count,
    amount
  from {{ ref('daily_revenue') }}
  where
    order_date between (select min(finance.order_date) from finance) and (select max(finance.order_date) from finance)
),

differences as (
  select
    coalesce(o.order_date, f.order_date) as order_date,
    coalesce(o.payment_method, f.payment_method) as payment_method,
    coalesce(o.order_count, 0) - coalesce(f.order_count, 0) as order_count_diff,
    coalesce(o.amount, 0) - coalesce(f.amount, 0) as amount_diff
  from ours as o
  full outer join finance as f
    on o.order_date = f.order_date and o.payment_method = f.payment_method
)

select
  d.*,
  k.order_count_diff as known_order_count_diff,
  k.amount_diff as known_amount_diff
from differences as d
left join {{ ref('known_revenue_differences') }} as k
  on d.order_date = k.order_date and d.payment_method = k.payment_method
where
  d.order_count_diff != coalesce(k.order_count_diff, 0)
  or d.amount_diff != coalesce(k.amount_diff, 0)
