{{ config(severity='warn') }}
-- Every live order normally has a payment within minutes, so a cluster of these means lost payment events.
select
  o.order_id,
  o.created_at,
  o.order_status
from {{ ref('orders_current') }} as o
left join {{ ref('payments_current') }} as p on o.order_id = p.order_id
where not o.is_deleted and p.payment_id is null
