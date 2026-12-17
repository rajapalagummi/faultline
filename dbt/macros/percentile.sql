{% macro percentile(column, fraction, partition) -%}
{%- if target.type == 'bigquery' -%}
percentile_cont({{ column }}, {{ fraction }}) over (partition by {{ partition }})
{%- else -%}
quantile_cont({{ column }}, {{ fraction }}) over (partition by {{ partition }})
{%- endif -%}
{%- endmacro %}

{% macro seconds_between(start, finish) -%}
{{ dbt.datediff(start, finish, 'second') }}
{%- endmacro %}

{% macro incremental_strategy() -%}
{{ return('merge' if target.type == 'bigquery' else 'delete+insert') }}
{%- endmacro %}
