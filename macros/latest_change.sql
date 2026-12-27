{#-
  The two rules every current-state model shares.

  new_changes:   which events to read. Incremental runs read by ARRIVAL time (ingested_at), so an event that
                 happened days ago but landed today is still picked up, then drop every event that is not newer
                 (by lsn) than the row already stored, so a late or repeated event can never undo a newer state.
  latest_change: one event per id. The highest lsn wins; a repeated event keeps its first copy, which makes
                 an incremental run and a full refresh choose the same row.
-#}
{% macro new_changes(events, id) -%}
  select e.*
  from {{ events }} as e
  {% if is_incremental() %}
  left join {{ this }} as stored on stored.{{ id }} = e.{{ id }}
  where e.ingested_at >= (
      -- an empty table has no watermark: read everything
      select timestamp_sub(
        coalesce(max(ingested_at), timestamp '1970-01-02 00:00:00+00'),
        interval {{ var('incremental_lookback_hours') }} hour
      )
      from {{ this }}
    )
    and (stored.{{ id }} is null or e.lsn > stored.lsn)
  {% endif %}
{%- endmacro %}

{% macro latest_change(id) -%}
  qualify row_number() over (partition by {{ id }} order by lsn desc, ingested_at, kafka_offset) = 1
{%- endmacro %}
