select
    customer_id,
    session_number,
    min(occurred_at) as started_at,
    max(occurred_at) as ended_at,
    count(*) as events,
    count(distinct page) as pages
from {{ ref('event_sessions') }}
group by customer_id, session_number
