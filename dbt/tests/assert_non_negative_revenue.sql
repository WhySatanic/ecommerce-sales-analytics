select snapshot_date, order_id, net_revenue
from {{ ref('stg_sales_orders') }}
where net_revenue < 0

