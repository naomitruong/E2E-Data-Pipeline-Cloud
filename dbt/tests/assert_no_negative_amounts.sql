select order_id, amount
from {{ref('order_silver')}}
where amount < 0