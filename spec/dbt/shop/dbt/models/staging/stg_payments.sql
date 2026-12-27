select
    id as payment_id,
    order_id,
    method,
    status,
    cast(amount_cents / 100.0 as decimal(16, 2)) as amount,
    updated_at
from {{ source('raw', 'payments') }}
