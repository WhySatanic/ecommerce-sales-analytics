select
    order_date,
    count(*)::integer as orders_count,
    count(distinct customer_id)::integer as customers_count,
    sum(total_quantity)::integer as units_sold,
    round(sum(gross_amount)::numeric, 2)::double precision as gross_merchandise_value,
    round(sum(net_revenue)::numeric, 2)::double precision as net_revenue,
    round(sum(discount_amount)::numeric, 2)::double precision as discount_amount,
    round(avg(net_revenue)::numeric, 2)::double precision as average_order_value,
    round((sum(discount_amount) / nullif(sum(gross_amount), 0) * 100)::numeric, 2)::double precision as discount_rate_pct
from {{ ref('stg_sales_orders') }}
group by order_date
