{{ config(materialized='view') }}

-- Customer history with readable PII. Grant access to this dataset only to people who need it.
select
  id as customer_id,
  first_name,
  last_name,
  email,
  phone,
  is_test,
  created_at,
  dbt_valid_from as valid_from,
  dbt_valid_to as valid_to,
  dbt_valid_to is null as is_current
from {{ ref('customers_snapshot') }}
