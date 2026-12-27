with source as (

    select * from {{ source('raw', 'customers') }}

)

select
    id as customer_id,
    lower(trim(email)) as email,
    first_name || ' ' || last_name as full_name,
    country as country_code,
    created_at,
    updated_at
from source
