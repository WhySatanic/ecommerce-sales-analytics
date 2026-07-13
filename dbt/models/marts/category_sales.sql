select
    order_date,
    category,
    count(distinct order_id)::integer as orders_count,
    sum(quantity)::integer as units_sold,
    round(sum(gross_amount)::numeric, 2)::double precision as gross_merchandise_value,
    round(sum(net_revenue)::numeric, 2)::double precision as net_revenue,
    round(sum(gross_amount - net_revenue)::numeric, 2)::double precision as discount_amount
from {{ ref('stg_sales_order_items') }}
group by order_date, category
