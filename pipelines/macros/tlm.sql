{# Arrival watermark: the newest raw arrival already reflected in this model (D11). #}
{% macro watermark(col='src_loaded_at') -%}
  (SELECT coalesce(max({{ col }}), TIMESTAMP '1900-01-01') FROM {{ this }})
{%- endmacro %}

{# Channel id from the dictionary, resolved when the model runs. #}
{% macro ch(name) -%}
  {%- if execute -%}
    {%- set r = run_query("SELECT channel_id FROM lake.ref.channels WHERE name = '" ~ name ~ "'") -%}
    {{ r.columns[0].values()[0] }}
  {%- else -%}0{%- endif -%}
{%- endmacro %}

{# Stamp the DuckLake snapshot this model's transaction creates (who, what, which git sha). #}
{% macro stamp() -%}
  CALL lake.set_commit_message('dbt', 'dbt {{ this }} git={{ env_var("GIT_SHA", "nogit") }} invocation={{ invocation_id }}')
{%- endmacro %}

{# Day-block recompute (article-review test 6). affected = days with rows that ARRIVED since this model last ran;
   core = affected days plus the day before each; the model recomputes over [min(core) - 1 day, max(core) + 2 days)
   and keeps rows whose day is in core; delete+insert on `day` replaces exactly the core days. #}
{% macro core_days(chans=none) -%}
  {%- if var('backfill_from', none) -%}
  {#- Backfill one slice of days [backfill_from, backfill_to), e.g. one worker of a parallel backfill (D3). The
      day before and after still come in through core_input, so windows across a slice edge are the same. -#}
  (SELECT unnest(range(TIMESTAMP '{{ var("backfill_from") }}', TIMESTAMP '{{ var("backfill_to") }}', INTERVAL 1 DAY)) AS d)
  {%- elif is_incremental() -%}
  (SELECT DISTINCT d FROM (
     SELECT date_trunc('day', scet) AS d FROM {{ source('tlm', 'telemetry') }}
       WHERE {% if chans %}channel_id IN ({{ chans }}) AND {% endif %}loaded_at > {{ watermark() }}
     UNION ALL
     SELECT date_trunc('day', scet) - INTERVAL 1 DAY FROM {{ source('tlm', 'telemetry') }}
       WHERE {% if chans %}channel_id IN ({{ chans }}) AND {% endif %}loaded_at > {{ watermark() }}))
  {%- else -%}
  (SELECT DISTINCT date_trunc('day', scet) AS d FROM {{ source('tlm', 'telemetry') }}{% if chans %} WHERE channel_id IN ({{ chans }}){% endif %})
  {%- endif -%}
{%- endmacro %}

{% macro core_input(chans=none) -%}
  (SELECT * FROM {{ source('tlm', 'telemetry') }}
   WHERE {% if chans %}channel_id IN ({{ chans }}) AND {% endif %}scet >= (SELECT min(d) FROM {{ core_days(chans) }}) - INTERVAL 1 DAY
     AND scet <  (SELECT max(d) FROM {{ core_days(chans) }}) + INTERVAL 2 DAY)
{%- endmacro %}
