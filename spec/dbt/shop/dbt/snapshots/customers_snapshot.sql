{% snapshot customers_snapshot %}

{{
    config(
        unique_key='customer_id',
        strategy='timestamp',
        updated_at='updated_at',
        hard_deletes='invalidate'
    )
}}

select customer_id, email, country_code, updated_at from {{ ref('stg_customers') }}

{% endsnapshot %}
