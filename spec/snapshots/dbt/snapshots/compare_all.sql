{% snapshot compare_all %}
{{ config(strategy='check', check_cols='all', invalidate_hard_deletes=true) }}
select * from {{ source('shop', 'customers') }}
{% endsnapshot %}
