select order_date
from {{ ref('daily_sales_kpis') }}
where abs(gross_merchandise_value - net_revenue - discount_amount) > 0.02
