{# Use the configured schema verbatim (staging, intermediate, marts, snapshots) instead of
   dbt's default "<target>_<custom>" prefixing, so the warehouse matches the documented layout. #}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {{ (custom_schema_name or target.schema) | trim }}
{%- endmacro %}
