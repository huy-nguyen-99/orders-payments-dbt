select
  a.customer_id,
  a.valid_from,
  a.valid_to,
  b.valid_from as other_valid_from
from {{ ref('customers_history') }} as a
inner join {{ ref('customers_history') }} as b
  on
    a.customer_id = b.customer_id
    and a.valid_from < b.valid_from
    and (a.valid_to is null or a.valid_to > b.valid_from)
