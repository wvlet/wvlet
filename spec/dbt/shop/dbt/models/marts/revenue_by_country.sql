select
    coalesce(c.country_code, '{{ var("unknown_country") }}') as country_code,
    count(*) as orders,
    sum(o.paid_amount) as revenue
from {{ ref('fct_orders') }} as o
left join {{ ref('stg_customers') }} as c on c.customer_id = o.customer_id
where o.status in ('{{ var("paid_statuses") | join("', '") }}')
group by 1
