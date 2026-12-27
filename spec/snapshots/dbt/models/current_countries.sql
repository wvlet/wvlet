{{ config(materialized='table') }}
select id, country, dbt_valid_from
from {{ ref('updated_at') }}
where dbt_valid_to is null
