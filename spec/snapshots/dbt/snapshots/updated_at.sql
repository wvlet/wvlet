{% snapshot updated_at %}
{{ config(strategy='timestamp', updated_at='updated_at', hard_deletes='invalidate') }}
select * from {{ source('shop', 'customers') }}
{% endsnapshot %}
