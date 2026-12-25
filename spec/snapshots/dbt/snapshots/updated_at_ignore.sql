{% snapshot updated_at_ignore %}
{{ config(strategy='timestamp', updated_at='updated_at') }}
select * from {{ source('shop', 'customers') }}
{% endsnapshot %}
