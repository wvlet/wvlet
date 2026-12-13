-- depends_on: {{ ref('raw_payments') }}
select
    payment_method,
    count(*) as payments,
    sum(amount) as amount
from {{ source('jaffle_raw', 'payments') }}
group by payment_method
