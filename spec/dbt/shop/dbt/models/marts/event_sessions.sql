with ordered as (

    select
        *,
        lag(occurred_at) over (partition by customer_id order by occurred_at, event_id) as previous_at
    from {{ ref('stg_events') }}

),

marked as (

    select
        *,
        case
            when previous_at is null then 1
            when occurred_at > previous_at + interval '{{ var("session_gap_minutes") }} minutes' then 1
            else 0
        end as starts_session
    from ordered

)

select
    event_id,
    customer_id,
    page,
    occurred_at,
    sum(starts_session) over (
        partition by customer_id order by occurred_at, event_id
        rows between unbounded preceding and current row
    ) as session_number
from marked
