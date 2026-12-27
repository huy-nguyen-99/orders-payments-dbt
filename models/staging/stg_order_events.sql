-- Every order change event, renamed, with empty text as null. Repeats are kept: the current-state model resolves them.
select
  event_id,
  kafka_offset,
  op,
  lsn,
  source_ts,
  ingested_at,
  id as order_id,
  user_id as customer_id,
  nullif(status, '') as order_status,
  created_at,
  updated_at,
  op = 'd' as is_deleted
from {{ source('raw', 'cdc_orders') }}
