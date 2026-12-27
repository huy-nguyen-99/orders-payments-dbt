{#- Salted, because an unsalted hash of a phone number can be reversed by trying every number. -#}
{% macro pii_hash(column) -%}
  {%- set salt = env_var('PII_HASH_SALT', '') -%}
  {%- if not salt and target.name == 'sandbox' -%}
    {%- set salt = 'sandbox-only-salt' -%}
  {%- elif not salt and execute -%}
    {%- do exceptions.raise_compiler_error('Set PII_HASH_SALT: only the sandbox target has a default') -%}
  {%- endif -%}
  to_hex(sha256(concat('{{ salt }}', lower(trim({{ column }})))))
{%- endmacro %}
