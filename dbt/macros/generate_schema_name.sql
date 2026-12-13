{# Use the configured schema names as-is (STAGING, MARTS, EVAL) instead of dbt's default RAW_STAGING etc. #}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {{ (custom_schema_name or target.schema) | trim | upper }}
{%- endmacro %}
