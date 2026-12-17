{# on-run-end: publish every model tagged derived_channel into lake.ref.derived_channels, so displays, notebooks and
   the MCP server can list derived channels next to raw ones. Only the ops target publishes; dev builds stay private. History is the DuckLake snapshot history. #}
{% macro register_derived_channels() %}
  {%- if execute and target.name == 'ops' -%}
    {%- set rows = [] -%}
    {%- for n in graph.nodes.values() if n.resource_type == 'model' and 'derived_channel' in n.tags -%}
      {%- set m = n.config.meta -%}
      {%- do rows.append("('" ~ m.channel ~ "','" ~ n.name ~ "','" ~ n.relation_name | replace('"', '') ~ "','"
            ~ m.get('units', '') ~ "','" ~ m.get('owner', '') ~ "'," ~ (m.get('inputs', []) | list | tojson | replace('"', "'"))
            ~ "::VARCHAR[],'" ~ m.get('description', '') ~ "','" ~ n.checksum.checksum[:16] ~ "','" ~ env_var('GIT_SHA', 'nogit') ~ "', now())") -%}
    {%- endfor -%}
    BEGIN;
    CALL lake.set_commit_message('dbt', 'dbt registry git={{ env_var("GIT_SHA", "nogit") }} invocation={{ invocation_id }}');
    CREATE TABLE IF NOT EXISTS lake.ref.derived_channels (channel VARCHAR, model VARCHAR, relation VARCHAR, units VARCHAR,
      owner VARCHAR, inputs VARCHAR[], description VARCHAR, sql_checksum VARCHAR, git_sha VARCHAR, registered_at TIMESTAMP);
    DELETE FROM lake.ref.derived_channels;
    {% if rows %}INSERT INTO lake.ref.derived_channels VALUES {{ rows | join(', ') }};{% endif %}
    COMMIT;
  {%- else -%} SELECT 1 {%- endif -%}
{% endmacro %}
