select
    id as event_id,
    customer_id,
    page,
    event_time as occurred_at
from {{ source('raw', 'events') }}
