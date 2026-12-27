{#- A source column that may not exist yet (payments.gateway was added mid-week): NULL until it does. -#}
{% macro optional_column(relation, column, data_type) -%}
  {%- set found = [] -%}
  {%- if execute -%}
    {%- for c in adapter.get_columns_in_relation(relation) if c.name | lower == column -%}
      {%- do found.append(c.name) -%}
    {%- endfor -%}
  {%- endif -%}
  {%- if found -%} nullif({{ column }}, '') {%- else -%} cast(null as {{ data_type }}) {%- endif -%}
{%- endmacro %}
