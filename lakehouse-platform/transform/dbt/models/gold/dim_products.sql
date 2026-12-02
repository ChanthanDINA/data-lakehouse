select product_id, product_name, product_category, fee_rate
from {{ ref('products') }}
