{{ config(
    partition_by={'field': 'order_date', 'data_type': 'date'},
    cluster_by=['payment_method']
) }}

-- Rebuilt in full: a return changes the revenue of the day the order was created, days earlier.
select
  order_date,
  payment_method,
  count(distinct order_id) as order_count,
  cast(sum(amount_cents) as numeric) / 100 as amount
from {{ ref('revenue_payments') }}
where exclusion_reason is null
group by order_date, payment_method
