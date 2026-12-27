-- One row per live payment, with the reason it is left out of revenue (null = counted). Finance's rules live here.
-- A table, not a view: readers of a BigQuery view also need access to what it reads, here down to raw PII.
select
  p.payment_id,
  p.order_id,
  o.customer_id,
  date(o.created_at, 'UTC') as order_date,
  p.payment_method,
  p.amount_cents,
  p.gateway,
  case
    when o.order_id is null then 'order missing'
    when o.is_deleted then 'order deleted'
    when coalesce(p.payment_status, '') != 'success' then 'payment not successful'
    when o.order_status = 'returned' then 'order returned'
    when c.is_test then 'test customer'
  end as exclusion_reason
from {{ ref('payments_current') }} as p
left join {{ ref('orders_current') }} as o on p.order_id = o.order_id
-- left join: an order whose customer is not in the export is still revenue
left join {{ ref('stg_customers') }} as c on o.customer_id = c.customer_id
where not p.is_deleted
