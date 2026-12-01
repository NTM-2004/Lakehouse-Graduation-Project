{#
  T-03 | Ghi đè tên schema của dbt để dùng thẳng custom_schema_name (silver, gold) thay vì ghép target_custom.
  Owner: Minh | Reviewer: Kiên
#}

{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
