{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='payment_id',
    partition_by={'field': 'created_at', 'data_type': 'timestamp', 'granularity': 'day'},
    cluster_by=['payment_id'],
    on_schema_change='append_new_columns'
) }}

with changes as (
  {{ new_changes(ref('stg_payment_events'), 'payment_id') }}
)

select
  payment_id,
  order_id,
  payment_method,
  amount_cents,
  payment_status,
  gateway,
  created_at,
  updated_at,
  is_deleted,
  lsn,
  ingested_at
from changes
where true
{{ latest_change('payment_id') }}
