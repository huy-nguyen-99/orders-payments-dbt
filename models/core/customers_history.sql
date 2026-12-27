{{ config(materialized='table', cluster_by=['customer_id']) }}

-- Customer history for general use: PII only as salted hashes, so a change is visible but its value is not.
select
  customer_id,
  is_test,
  {{ pii_hash('email') }} as email_hash,
  {{ pii_hash('phone') }} as phone_hash,
  created_at,
  valid_from,
  valid_to,
  is_current
from {{ ref('customers_history_pii') }}
