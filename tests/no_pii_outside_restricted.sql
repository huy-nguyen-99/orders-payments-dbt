-- depends_on: {{ ref('customers_history') }}, {{ ref('daily_revenue') }}, {{ ref('revenue_payments') }}
{% set schemas = [ref('stg_customers').schema, ref('customers_history').schema, ref('daily_revenue').schema] %}
{% for s in schemas %}
select table_schema, table_name, column_name
from `{{ target.project }}`.`{{ s }}`.INFORMATION_SCHEMA.COLUMNS
where lower(column_name) in ('first_name', 'last_name', 'email', 'phone')
{% if not loop.last %}union all{% endif %}
{% endfor %}
