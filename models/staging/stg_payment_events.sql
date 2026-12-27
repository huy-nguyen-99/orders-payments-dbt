-- Every payment change event, renamed, with empty text as null. Repeats are kept: the current-state model resolves
-- them.
select
  event_id,
  kafka_offset,
  op,
  lsn,
  source_ts,
  ingested_at,
  id as payment_id,
  order_id,
  nullif(payment_method, '') as payment_method,
  amount as amount_cents,
  nullif(status, '') as payment_status,
  {{ optional_column(source('raw', 'cdc_payments'), 'gateway', 'string') }} as gateway,
  created_at,
  updated_at,
  op = 'd' as is_deleted
from {{ source('raw', 'cdc_payments') }}
