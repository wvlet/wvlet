{{ config(materialized='incremental', unique_key='order_id') }}

select
    order_id,
    customer_id,
    order_date,
    amount
from {{ ref('orders') }}
where status in (
    {%- for s in var('completed_statuses') -%}
    '{{ s }}'{% if not loop.last %}, {% endif %}
    {%- endfor -%}
)
{% if is_incremental() %}
  and order_date > (select max(order_date) from {{ this }})
{% endif %}
