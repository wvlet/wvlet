{# Introspects the warehouse, which the converter can't do #}
{% set cols = adapter.get_columns_in_relation(ref('stg_orders')) %}
select
    {% for c in cols %}{{ c.name }}{% if not loop.last %}, {% endif %}{% endfor %}
from {{ ref('stg_orders') }}
