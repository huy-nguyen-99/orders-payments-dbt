{% snapshot customers_snapshot %}

{{ config(
    unique_key='id',
    strategy='timestamp',
    updated_at='updated_at',
    hard_deletes='invalidate'
) }}

-- Each export replaces the last one, so this must run once per export or that version is lost.
select * from {{ source('raw', 'customers') }}

{% endsnapshot %}
