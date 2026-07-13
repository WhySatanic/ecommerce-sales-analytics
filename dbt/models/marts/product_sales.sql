select
    order_date,
    product_id,
    product_name,
    category,
    count(distinct order_id)::integer as orders_count,
    sum(quantity)::integer as units_sold,
    round(sum(net_revenue)::numeric, 2)::double precision as net_revenue
from {{ ref('stg_sales_order_items') }}
group by order_date, product_id, product_name, category
