{{
    config(
        materialized='incremental',
        unique_key='order_id',
        post_hook="delete from {{ this }} where order_id not in (select order_id from {{ ref('stg_orders') }})"
    )
}}

with payments as (

    select
        order_id,
        sum(case when status = 'success' then amount else 0 end) as paid_amount,
        count(case when status = 'failed' then 1 end) as failed_payments,
        max(updated_at) as updated_at
    from {{ ref('stg_payments') }}
    group by order_id

)

select
    o.order_id,
    o.customer_id,
    o.status,
    o.ordered_on,
    coalesce(p.paid_amount, 0) as paid_amount,
    coalesce(p.failed_payments, 0) as failed_payments,
    greatest(o.updated_at, coalesce(p.updated_at, o.updated_at)) as updated_at
from {{ ref('stg_orders') }} as o
left join payments as p on p.order_id = o.order_id

{% if is_incremental() %}
where greatest(o.updated_at, coalesce(p.updated_at, o.updated_at))
    >= (select max(updated_at) from {{ this }})
{% endif %}
