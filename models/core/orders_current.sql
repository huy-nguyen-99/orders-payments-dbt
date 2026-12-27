{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='order_id',
    partition_by={'field': 'created_at', 'data_type': 'timestamp', 'granularity': 'day'},
    cluster_by=['order_id'],
    on_schema_change='append_new_columns'
) }}

with changes as (
  {{ new_changes(ref('stg_order_events'), 'order_id') }}
)

select
  order_id,
  customer_id,
  order_status,
  created_at,
  updated_at,
  is_deleted,
  lsn,
  ingested_at
from changes
where true
{{ latest_change('order_id') }}
