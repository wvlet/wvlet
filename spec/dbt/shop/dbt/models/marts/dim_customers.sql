with orders as (

    select
        customer_id,
        count(*) as orders,
        sum(case when status in ('{{ var("paid_statuses") | join("', '") }}') then paid_amount else 0 end) as revenue,
        min(ordered_on) as first_order_on,
        max(ordered_on) as last_order_on
    from {{ ref('fct_orders') }}
    group by customer_id

)

select
    c.customer_id,
    c.email,
    c.full_name,
    n.name as country,
    n.region,
    coalesce(o.orders, 0) as orders,
    coalesce(o.revenue, 0) as revenue,
    o.first_order_on,
    o.last_order_on
from {{ ref('stg_customers') }} as c
left join orders as o on o.customer_id = c.customer_id
left join {{ ref('countries') }} as n on n.code = c.country_code
