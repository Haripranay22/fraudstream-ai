{# ISO-8601 UTC "2026-09-01T13:05:07.123Z" (#33) -> TIMESTAMP_NTZ in UTC; NULL if it doesn't parse #}
{% macro parse_ts(expr) -%}
    TRY_TO_TIMESTAMP_NTZ({{ expr }}::STRING, 'YYYY-MM-DD"T"HH24:MI:SS.FF3"Z"')
{%- endmacro %}
