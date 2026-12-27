-- The latest customer export without its PII. Models outside restricted/ read customers from here.
select
  id as customer_id,
  is_test,
  created_at,
  updated_at
from {{ source('raw', 'customers') }}
