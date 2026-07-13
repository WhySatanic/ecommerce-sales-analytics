select
    i.snapshot_date,
    i.order_date,
    i.order_id,
    i.line_number,
    i.customer_id,
    i.product_id,
    i.product_name,
    p.category,
    i.unit_price::double precision as unit_price,
    i.quantity,
    i.gross_amount::double precision as gross_amount,
    i.discount_pct::double precision as discount_pct,
    i.net_revenue::double precision as net_revenue,
    i.ingested_at
from {{ source('raw', 'sales_order_items') }} i
left join {{ source('raw', 'product_catalog') }} p
  on i.snapshot_date = p.snapshot_date and i.product_id = p.product_id
