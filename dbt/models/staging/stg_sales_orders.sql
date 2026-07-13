select
    snapshot_date,
    order_date,
    order_id,
    customer_id,
    gross_amount::double precision as gross_amount,
    net_revenue::double precision as net_revenue,
    discount_amount::double precision as discount_amount,
    total_products,
    total_quantity,
    ingested_at
from {{ source('raw', 'sales_orders') }}
