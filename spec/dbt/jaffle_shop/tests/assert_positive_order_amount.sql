-- Orders with payments must not have a negative amount
select order_id, amount
from {{ ref('orders') }}
where amount < 0
