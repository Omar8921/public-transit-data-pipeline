{# Send this project's analytics models to analytics. Keep normal dbt naming elsewhere. #}
{% macro generate_schema_name(custom_schema_name=none, node=none) -%}
    {% if node and node.package_name == 'transit' and custom_schema_name == 'analytics' %}
        {{ return('analytics') }}
    {% endif %}
    {{ return(dbt.default__generate_schema_name(custom_schema_name, node)) }}
{%- endmacro %}
